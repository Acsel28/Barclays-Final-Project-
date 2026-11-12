# Phase 6 Replay Demo

Kafka-only replay MVP: the replay service indexes `deadletter.trade`, republishes
to each record's `originalTopic`, and detects success/re-failure using DLQ offsets.

## Prerequisites

- Kafka running: `make up`
- Shared library installed:
  `cd libs/capstone-events-common && mvn install`
- Harness and replay service built (or run with `mvn spring-boot:run`).

## Before the demo — start from an empty DLQ

The Phase 6 run left demo records in `deadletter.trade`. Purge the broker volume
so the "watch the DLQ fill up" moment is clean:

```bash
make clean && make up
```

Then rebuild/restart the harness and replay service. To clear only the harness's
in-memory idempotency and run counters without a restart:

```bash
curl -X POST 'localhost:8091/api/harness/reset'
```

## Terminal A — harness with exhaust ON

```bash
cd services/dlq-harness
mvn -q spring-boot:run -Dspring-boot.run.jvmArguments='-Dharness.exhaust=true'
```

The exhaust flag can also be flipped at runtime:

```bash
curl -X POST 'localhost:8091/api/harness/exhaust?enabled=true'
curl -X POST 'localhost:8091/api/harness/exhaust?enabled=false'
curl -s localhost:8091/api/harness/exhaust
```

## Terminal B — replay service

```bash
cd services/replay-service
mvn -q spring-boot:run
```

Wait for `http://localhost:8085/actuator/health` to be `UP`.

## Terminal C — send 5 simulateTimeout records

```bash
cd services/trade-producer
mvn -q spring-boot:run -Dspring-boot.run.arguments="--count=5 --scenario=SIMULATE_TIMEOUT --seed=100 --output-dir=./target/replay-demo-data"
```

With exhaust ON, every attempt throws transient: 3 retries (1s/2s/4s) then DLQ.
The 5 records share a partition, so retries are sequential: allow ~40s. Kafka UI
or `make dlq-peek` then shows 5 records with `retryCount=3`,
`errorType=TRANSIENT`.

## Terminal C — inspect the index

```bash
curl -s 'localhost:8085/api/replay/dlq?size=10' | python3 -m json.tool
```

Each entry reports `dlqPartition` and `dlqOffset` (offsets are per partition).
Pick one `messageId` whose `errorType` is `TRANSIENT` (call it `MSG-000XXX`).

## Terminal C — turn exhaust off

```bash
curl -X POST 'localhost:8091/api/harness/exhaust?enabled=false'
```

## Terminal C — replay one

```bash
curl -X POST 'localhost:8085/api/replay/MSG-000XXX?replayedBy=tanay'
```

Expected:

```json
{"replayId":"...","messageId":"MSG-000XXX","originalTopic":"trade.raw","replayCount":1}
```

Terminal A logs `OK tradeId=... messageId=MSG-000XXX`.
`deadletter.trade` gets **no new entry** (success).

The replay strips the test-only `simulateTimeout` header, so the republished
record is processed cleanly.

## Terminal C — replay again

Immediately after success the service cannot yet distinguish "in flight" from
"succeeded", so it returns `409 IN_FLIGHT` inside the 30s window:

```bash
curl -X POST 'localhost:8085/api/replay/MSG-000XXX?replayedBy=tanay'
# 409 {"error":"IN_FLIGHT",...}
```

Wait for the window, then replay again. The message has not re-failed, so it is
treated as succeeded:

```bash
sleep 31
curl -X POST 'localhost:8085/api/replay/MSG-000XXX?replayedBy=tanay'
# 409 {"error":"ALREADY_SUCCEEDED","messageId":"MSG-000XXX"}   <- the money shot
```

## Terminal C — history

```bash
curl -s 'localhost:8085/api/replay/history?limit=20' | python3 -m json.tool
```

Expected (newest first): `REPLAY_REJECTED` (`ALREADY_SUCCEEDED`),
`REPLAY_REQUESTED`, `REPLAY_REJECTED` (`IN_FLIGHT`), `REPLAY_REQUESTED`,
`REPLAY_PUBLISHED`, `REPLAY_REQUESTED`.

## Terminal C — batch and peek

```bash
curl -s 'localhost:8085/api/replay/dlq/MSG-000003' | python3 -m json.tool
curl -X POST -H 'Content-Type: application/json' \
  -d '{"messageIds":["MSG-000003","MSG-PERM-999"]}' \
  'localhost:8085/api/replay/batch?replayedBy=tanay'
# {"requested":2,"published":1,"rejected":1}
# >50 ids -> 400 {"error":"Max 50 per batch"}
```

## Terminal C — the re-failure path

Turn exhaust back on:

```bash
curl -X POST 'localhost:8091/api/harness/exhaust?enabled=true'
```

Replay a **different** messageId that has not been successfully replayed yet
(its idempotency state is `FAILED`, so the harness will process the replay):

```bash
curl -X POST 'localhost:8085/api/replay/MSG-000YYY?replayedBy=tanay'
# 200, replayCount=1
```

Wait ~10s. Exhaust makes the harness fail every attempt, so a **new
`(dlqPartition, dlqOffset)` entry** appears for `MSG-000YYY`. The replay service
sees the newer entry and allows another replay:

```bash
curl -X POST 'localhost:8085/api/replay/MSG-000YYY?replayedBy=tanay'
# 200, replayCount=2
```

After 3 total replays, another re-failure is capped:

```bash
# replay #3 -> 200, replayCount=3
# replay #4 (after another re-failure) -> 429 {"error":"MAX_REPLAYS",...}
```

## Malformed / PERMANENT

Turn exhaust **off** first (exhaust is checked before parsing, so a malformed
record would otherwise fail transiently). Then send a unique malformed record:

```bash
curl -X POST 'localhost:8091/api/harness/exhaust?enabled=false'
printf 'messageId:MSG-PERM-999\t{"bad":' | \
  docker exec -i capstone-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic trade.raw --property parse.headers=true
sleep 3
```

Its DLQ entry has `errorType=PERMANENT`. Replaying it is rejected immediately:

```bash
curl -X POST 'localhost:8085/api/replay/MSG-PERM-999?replayedBy=tanay'
# 422 {"error":"NOT_REPLAYABLE","messageId":"MSG-PERM-999"}
```

## Cold start

The index listener uses `AckMode.MANUAL` and never acknowledges, so
`replay-group` keeps no committed offsets. Restart the replay service and it
re-scans `deadletter.trade` from earliest, rebuilding the index. (If you have an
old committed group offset from an earlier experiment, delete the `replay-group`
or reset its offsets.)

## v1 limitations

1. Replay audit history and the DLQ index are in-memory; they are rebuilt from
   Kafka on restart (audit history is lost on restart).
2. Idempotency state is in-memory (harness + shared-lib default); M5's CouchDB
   impl makes it durable.
3. `PERMANENT` (malformed) payloads are not replayable in v1; editing payloads
   is a stretch goal.
4. Replay success is inferred from "no newer DLQ entry after the in-flight
   window"; there is no success-topic listener. Freshness uses the DLQ record's
   Kafka timestamp (not consumption order, which is unstable across partitions),
   and identity is `(dlqPartition, dlqOffset)`. Ties on the Kafka timestamp are
   broken by `(partition, offset)` for determinism.
5. The 30 s `in-flight-window-seconds` is an assumption tuned above local p99;
   production would derive it from measured p99 or replace it with a CouchDB
   replay-status check.

## Live-verified results

- First replay: 200, harness `parsed=1`, DLQ count unchanged.
- Immediate second: 409 `IN_FLIGHT`; after the window: 409 `ALREADY_SUCCEEDED`.
- Exhaust ON replay: 200, new DLQ entry, second replay 200 with `replayCount=2`.
- Three replays then another re-failure: 429 `MAX_REPLAYS`.
- Unique malformed record: 422 `NOT_REPLAYABLE`.
- Batch (one transient + one permanent): 200 with `published=1, rejected=1`;
  >50 ids: 400. Peek: 200, missing id: 404.
- Restart: `replay-group` has no committed offsets (`CURRENT-OFFSET -`) and the
  index rebuilds to the same size; in-memory history is empty.
