# replay-service

Phase 6 Kafka-only replay MVP. It indexes `deadletter.trade`, exposes a REST API
for inspection and controlled replay, and republishes each record to its
`originalTopic` with `replayId` / `replayCount` / `replayedBy` headers.

Port: **8085**. Uses the `replay-group` consumer group.

## Run

```bash
# from repo root, with Kafka up
make up
cd libs/capstone-events-common && mvn install
cd services/replay-service && mvn spring-boot:run
```

The full demo is in [`docs/replay-demo.md`](../../docs/replay-demo.md).

## API

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/replay/dlq?page=0&size=50&errorType=TRANSIENT` | List indexed DLQ entries, newest first |
| `GET` | `/api/replay/dlq/{messageId}` | Latest entry (payload + diagnostic headers) |
| `POST` | `/api/replay/{messageId}?replayedBy=tanay` | Replay one message |
| `POST` | `/api/replay/batch?replayedBy=tanay` | Replay `{"messageIds":[...]}` (max 50, 5/s) |
| `GET` | `/api/replay/history?limit=50` | Replay audit events |

Status mapping: `404 NOT_FOUND`, `422 NOT_REPLAYABLE`, `429 MAX_REPLAYS`,
`409 IN_FLIGHT | ALREADY_SUCCEEDED`, `200` on publish.

## Decision logic

| State | Result |
|---|---|
| No DLQ entry, no history | `NOT_FOUND` |
| Latest entry is `PERMANENT` | `NOT_REPLAYABLE` |
| First transient entry | `REPLAYABLE` |
| Same latest entry, inside the in-flight window | `IN_FLIGHT` |
| Same latest entry, past the window | `ALREADY_SUCCEEDED` |
| Newer DLQ entry after a replay, count < max | `REPLAYABLE` |
| Newer DLQ entry after a replay, count >= max | `MAX_REPLAYS` |

"Newer" compares `(dlqPartition, dlqOffset)`; a partition change counts as a
fresh entry. "Latest" uses the DLQ record's Kafka timestamp, not consumption
order (which is unstable across partitions). Timestamp ties are broken by
`(partition, offset)` for determinism.

The 30s `in-flight-window-seconds` is an assumption: it is tuned to exceed local
p99 end-to-end latency. A production deployment would derive it from measured
p99 or replace it with a CouchDB-backed replay-status check.

## Design notes and deviations

- **No DLQ→DLQ loop.** The replay service's own listener uses a log-and-skip
  `DefaultErrorHandler` (`setAckAfterHandle(false)`), not the spec's
  `ReplayErrorHandlerConfig` that republishes failures. A bad index must not
  create more DLQ records.
- **Cold start.** `dlqIndexListenerContainerFactory` uses `AckMode.MANUAL` and
  never acknowledges, so `replay-group` keeps no committed offsets. A restart
  re-scans `deadletter.trade` from earliest and rebuilds the in-memory index.
- **Header hygiene.** Replay strips all `kafka_dlt-*` framework headers, the
  diagnostic headers (`errorType`, `errorClass`, `errorMessage`, `retryCount`,
  `firstFailureTs`, `original*`, `failed*`), and the test-only `simulateTimeout`
  header; it preserves the original `messageId` and business headers.
- **v1 stores.** DLQ index and replay audit are in-memory. M5's CouchDB replaces
  the audit repository; a restart loses history but rebuilds the index.
- **Batch v1** takes explicit `messageIds`; filter-based batch is a later
  enhancement.
- Malformed (`PERMANENT`) payloads are not replayable; payload editing is a
  stretch goal.

## Config (`application.yml`)

| Key | Default |
|---|---|
| `server.port` | `8085` |
| `spring.kafka.consumer.group-id` | `replay-group` |
| `replay.max-replays` | `3` |
| `replay.in-flight-window-seconds` | `30` |
| `replay.batch-max` | `50` |
| `replay.batch-rate-per-second` | `5` |

## Tests

`mvn test` — 10 tests covering the decision table, offset/partition identity,
out-of-order indexing, and the replay cap.
