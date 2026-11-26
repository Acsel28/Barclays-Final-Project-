# Phase 6 Replay Demo

Kafka-only replay MVP: the replay service indexes `deadletter.trade`, republishes
to each record's `originalTopic`, and infers no-new-failure status using DLQ offsets; this is not proof of business completion. The steps below adapt the harness demo to current authenticated APIs; the recorded results at the end remain historical.

## Prerequisites

- Start the integrated backend, Kafka, CouchDB and replay services from the repository root: `docker compose -f infra/docker-compose.yml up -d --build` after configuring `infra/.env`.
- The optional harness has its own `dlq-harness-group`; its parse results and injected failures are separate from backend business outcomes. It can observe the same events independently.
- For host-run harness/producer examples below, build their dependencies from the root with `mvn -pl services/dlq-harness,services/trade-producer -am install`. Avoid starting a second process on a port already used by a Compose container.
- Keep the backend available for session validation. USER may inspect DLQ, while replay requires SYSTEM_ADMIN. For Bash examples acquire cookies and the current CSRF token:

```bash
COOKIE=$(mktemp)
CSRF=$(curl -fsS -c "$COOKIE" http://localhost:8080/api/v1/auth/csrf | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')
curl -fsS -b "$COOKIE" -c "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" --data-urlencode "username=${BACKEND_USERNAME:-admin}" --data-urlencode "password=${BACKEND_PASSWORD:-DemoAdmin123!}" http://localhost:8080/api/v1/auth/login
CSRF=$(curl -fsS -b "$COOKIE" http://localhost:8080/api/v1/auth/session | python3 -c 'import json,sys; print(json.load(sys.stdin)["csrfToken"])')
```

Use configured credentials if defaults changed. PowerShell session/login equivalents are in `deployment.md`. Health and Prometheus do not need authentication.


## Before the demo — start from an empty DLQ

The heading reflects the original clean-DLQ rehearsal. Current demonstrations must preserve existing records, offsets and volumes. Record the baseline, choose an unused producer seed and track only the newly generated message IDs; no empty DLQ is required.

Do not use `make clean`, offset resets or volume deletion. If required, reset only the optional harness's process-local demo counters/idempotency, never the backend's persistent state:

```bash
curl -X POST 'localhost:8091/api/harness/reset'
```

This does not remove Kafka records or CouchDB data, and does not make a production pipeline reset necessary.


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

Skip this terminal if the Compose replay service is already running. Host default session validation points at backend port 8080; Compose uses backend service DNS. Wait for `http://localhost:8085/actuator/health` to be `UP`.

## Terminal C — send 5 simulateTimeout records

```bash
cd services/trade-producer
mvn -q spring-boot:run -Dspring-boot.run.arguments="--count=5 --scenario=SIMULATE_TIMEOUT --seed=100 --output-dir=./target/replay-demo-data"
```

With exhaust ON, every attempt throws transient: 3 retries (1s/2s/4s) then DLQ.
Partition assignment and existing backlog affect timing; inspect actual progress rather than assume a fixed 40s. Kafka UI
or authenticated DLQ inspection shows the new records with `retryCount=3`,
`errorType=TRANSIENT`.

## Terminal C — inspect the index

```bash
curl -s -b "$COOKIE" 'http://localhost:8085/api/replay/dlq?size=10' | python3 -m json.tool
```

Each entry reports `dlqPartition` and `dlqOffset` (offsets are per partition).
Pick one `messageId` whose `errorType` is `TRANSIENT` (call it `MSG-000XXX`).

## Terminal C — turn exhaust off

```bash
curl -X POST 'localhost:8091/api/harness/exhaust?enabled=false'
```

## Terminal C — replay one

```bash
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST 'http://localhost:8085/api/replay/MSG-000XXX'
```

Expected:

```json
{"replayId":"...","messageId":"MSG-000XXX","originalTopic":"trade.raw","replayCount":1}
```

Terminal A logs `OK tradeId=... messageId=MSG-000XXX`.
`deadletter.trade` gets **no new entry** for that attempt (an inference). Verify backend confirmation/exception persistence separately; harness parse success alone is not a business outcome.

The replay strips the test-only `simulateTimeout` header, so the republished
record is processed cleanly.

## Terminal C — replay again

Immediately after success the service cannot yet distinguish "in flight" from
"succeeded", so it returns `409 IN_FLIGHT` inside the 30s window:

```bash
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST 'http://localhost:8085/api/replay/MSG-000XXX'
# 409 {"error":"IN_FLIGHT",...}
```

Wait for the window, then replay again. The message has not re-failed, so it is
treated as succeeded:

```bash
sleep 31
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST 'http://localhost:8085/api/replay/MSG-000XXX'
# 409 {"error":"ALREADY_SUCCEEDED","messageId":"MSG-000XXX"}  (no new failure observed)
```

## Terminal C — history

```bash
curl -s -b "$COOKIE" 'http://localhost:8085/api/replay/history?limit=20' | python3 -m json.tool
```

Expected (newest first): `REPLAY_REJECTED` (`ALREADY_SUCCEEDED`),
`REPLAY_REQUESTED`, `REPLAY_REJECTED` (`IN_FLIGHT`), `REPLAY_REQUESTED`,
`REPLAY_PUBLISHED`, `REPLAY_REQUESTED`.

## Terminal C — batch and peek

```bash
curl -s -b "$COOKIE" 'http://localhost:8085/api/replay/dlq/MSG-000003' | python3 -m json.tool
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST -H 'Content-Type: application/json' \
  -d '{"messageIds":["MSG-000003","MSG-PERM-999"]}' \
  'localhost:8085/api/replay/batch'
# Example: {"requested":2,"published":1,"rejected":1,"failed":0,"results":[...]}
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
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST 'http://localhost:8085/api/replay/MSG-000YYY'
# 200, replayCount=1
```

Wait ~10s. Exhaust makes the harness fail every attempt, so a **new
`(dlqPartition, dlqOffset)` entry** appears for `MSG-000YYY`. The replay service
sees the newer entry and allows another replay:

```bash
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST 'http://localhost:8085/api/replay/MSG-000YYY'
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
curl -b "$COOKIE" -H "X-CSRF-TOKEN: $CSRF" -X POST 'http://localhost:8085/api/replay/MSG-PERM-999'
# 422 {"error":"NOT_REPLAYABLE","messageId":"MSG-PERM-999"}
```

## Cold start

The index listener uses `AckMode.MANUAL` and never acknowledges, so
`replay-group` keeps no committed offsets. Restart the replay service and it
re-scans `deadletter.trade` from earliest, rebuilding the index. An old committed group offset can limit the retained history available to this projection; do not delete groups or reset offsets as part of this runbook.

## v1 limitations

1. The DLQ projection rebuilds from retained Kafka records; replay history and audit are in memory and are lost, not rebuilt, on restart.
2. Harness/shared-library default idempotency is in memory. The actual backend already uses persistent CouchDB claims, leases/fences and business-duplicate reconciliation; these are different implementations.
3. `PERMANENT` (malformed) payloads are not replayable in v1; editing payloads
   is a stretch goal.
4. Replay success is inferred from "no newer DLQ entry after the in-flight
   window"; there is no success-topic listener. Freshness uses the DLQ record's
   Kafka timestamp (not consumption order, which is unstable across partitions),
   and identity is `(dlqPartition, dlqOffset)`. Ties on the Kafka timestamp are
   broken by `(partition, offset)` for determinism.
5. The 30 s `in-flight-window-seconds` is a configurable assumption, not a universal measured completion bound;
   production would derive it from measured p99 or replace it with a CouchDB
   replay-status check.

## Live-verified results

These are retained historical harness observations, not a new authenticated-backend verification run. Session/role/CSRF checks now apply before existing replay eligibility checks.

- First replay: 200, harness `parsed=1`, DLQ count unchanged.
- Immediate second: 409 `IN_FLIGHT`; after the window: 409 `ALREADY_SUCCEEDED`.
- Exhaust ON replay: 200, new DLQ entry, second replay 200 with `replayCount=2`.
- Three replays then another re-failure: 429 `MAX_REPLAYS`.
- Unique malformed record: 422 `NOT_REPLAYABLE`.
- Batch (one transient + one permanent): 200 with `published=1, rejected=1`;
  >50 ids: 400. Peek: 200, missing id: 404.
- Restart: `replay-group` has no committed offsets (`CURRENT-OFFSET -`) and the
  index rebuilds to the same size; in-memory history is empty.

Replay audit records the authenticated username; legacy `replayedBy` query input does not override that identity. Batch results include per-message outcomes and retain existing retry limits/validation. The frontend `/dlq` page supports search, details, status refresh and individual/batch confirmation dialogs; USER can view it but cannot replay.
