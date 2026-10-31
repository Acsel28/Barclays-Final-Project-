# Phase 7 — Load Test Results

Local Docker Desktop stack. Latency is measured from Kafka produce time to
ingestion parse success using the `trade.e2e.latency` timer. Throughput is
produced records divided by producer-call seconds. "Consumed" counts deliveries
(including retries). The load-test script warms the consumer group with 3
throwaway records, calls `POST /api/harness/reset`, then measures; this keeps
consumer startup lag out of the e2e latency and lets deterministic messageIds be
reused across scenarios.

## Key results (2026-10-31)

- **500 VALID trades at 50/s:** effective 49.7/s, p50 10.4 ms, p95 16.4 ms,
  0% DLQ, 0% duplicates.
- **Duplicate pass (same 500 messageIds):** 500/500 ignored by the idempotency
  gate (100%).
- **20 MALFORMED at 20/s:** 20/20 dead-lettered (100%, `reason=PERMANENT`), no
  successful parse to time (p50/p95 = n/a).
- **60 SIMULATE_TIMEOUT at 20/s:** 60 retry-triggering failures, 0 DLQ. p50
  9.7 s / p95 21.0 s because the 1 s retry backoff blocks the partition; at
  3/s the same scenario is p50 1.06 s / p95 2.70 s. Head-of-line blocking, not
  handler overhead.
- **Replay sample:** 2 TRANSIENT entries replayed, `published=2`, outcome
  `PUBLISHED=2`; a PERMANENT entry returned 422 with `NOT_REPLAYABLE=1`.

<!-- LOAD_RESULTS_START -->
| When (UTC) | Scenario | Produced | Consumed | Retried | DLQ | Dups | DLQ % | Dup % | p50 ms | p95 ms | Throughput/s | Notes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 2026-10-31T11:01:53Z | VALID | 500 | 500 | 0 | 0 | 0 | 0.0% | 0.0% | 10.4 | 16.4 | 49.7 | rate=50/s; seed=1; send=10.1s |
| 2026-10-31T11:02:10Z | VALID | 500 | 500 | 0 | 0 | 0 | 0.0% | 0.0% | 9.3 | 21.2 | 49.6 | pass 1/2; rate=50/s; seed=1; send=10.1s |
| 2026-10-31T11:02:22Z | VALID | 500 | 500 | 0 | 0 | 500 | 0.0% | 100.0% | n/a | n/a | 49.9 | pass 2/2; rate=50/s; seed=1; send=10.0s |
| 2026-10-31T11:02:34Z | MALFORMED | 20 | 20 | 0 | 20 | 0 | 100.0% | 0.0% | n/a | n/a | 19.5 | rate=20/s; seed=1; send=1.0s |
| 2026-10-31T11:03:07Z | SIMULATE_TIMEOUT | 60 | 120 | 60 | 0 | 0 | 0.0% | 0.0% | 9735.3 | 20997.6 | 19.8 | rate=20/s; seed=1; send=3.0s |
| 2026-10-31T11:03:26Z | SIMULATE_TIMEOUT | 9 | 18 | 9 | 0 | 0 | 0.0% | 0.0% | 1064.8 | 2702.3 | 3.0 | rate=3/s; seed=1; send=3.0s |
<!-- LOAD_RESULTS_END -->

## Replay sample

<!-- REPLAY_RESULTS_START -->
| When (UTC) | Requested | Published | Rejected | Outcomes |
|---|---:|---:|---:|---|
| 2026-10-31T11:04:35Z | 2 | 2 | 0 | PUBLISHED=2 |
<!-- REPLAY_RESULTS_END -->

## How to reproduce

```bash
make up               # Kafka + producer + harness + replay in Docker
make up-obs           # optional: add Prometheus + Grafana

make load-test        # 500 VALID at 50/s
make load-test-all    # valid, duplicate, malformed, timeout-retry
```

The load-test script works against either the Docker stack or host-run services
on the same ports. If you run services on the host instead, use
`make up-infra` and start `make producer-up`, `make harness-up`, and
`make replay-up` in separate terminals.

The load-test script warms the consumer group with 3 throwaway records, resets
the harness idempotency/counters, then measures. This keeps consumer startup
lag out of the e2e latency. Raw actuator endpoints while the services run:

- producer: `http://localhost:8090/actuator/prometheus`
- harness: `http://localhost:8091/actuator/prometheus`
- replay: `http://localhost:8085/actuator/prometheus`

## Reading the table

- **DLQ %** = `trades.deadletter` / produced.
- **Dup %** = `trades.duplicates.ignored` / produced.
- **p50/p95** are computed from the run-window histogram bucket deltas, so they
  do not depend on when the service started.
- The duplicate row is the second pass of the same `(count, seed, scenario)`;
  the first pass marks the messageIds `COMPLETED`, so the second pass is ignored
  by the idempotency gate.
- `SIMULATE_TIMEOUT` retries once and succeeds: retries > 0, DLQ = 0.
- `MALFORMED` is permanent and goes straight to the DLQ: p50/p95 = n/a.
