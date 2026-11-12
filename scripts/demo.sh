#!/usr/bin/env bash
# Non-interactive happy-path + failure-path demo.
# Usage:
#   make demo          paced (default, good for presenting)
#   make demo-fast     no pauses (good for verifying the whole flow)
set -euo pipefail

PAUSE=3
[[ "${FAST:-false}" == "true" ]] && PAUSE=0
PRODUCER="http://localhost:8090"
HARNESS="http://localhost:8091"
REPLAY="http://localhost:8085"

step() { echo; echo "════════ $1 ════════"; sleep "$PAUSE"; }

fail() { echo "  ERROR: $*" >&2; exit 1; }

wait_replay() {
  for _ in $(seq 1 30); do
    curl -fsS "$REPLAY/actuator/health" >/dev/null 2>&1 && return 0
    sleep 1
  done
  return 1
}

wait_processed() {
  local target=$1 timeout=${2:-30}
  for _ in $(seq 1 "$timeout"); do
    local done
    done=$(curl -fsS "$HARNESS/api/harness/stats" | python3 -c \
      'import sys,json; d=json.load(sys.stdin); print(d["parsed"]+d["parseFailures"]+d["duplicatesIgnored"])')
    [[ "$done" -ge "$target" ]] && return 0
    sleep 1
  done
  return 1
}

wait_parsed() {
  local target=$1 timeout=${2:-30}
  for _ in $(seq 1 "$timeout"); do
    local n
    n=$(curl -fsS "$HARNESS/api/harness/stats" | python3 -c \
      'import sys,json; print(json.load(sys.stdin)["parsed"])')
    [[ "$n" -ge "$target" ]] && return 0
    sleep 1
  done
  return 1
}

stat_value() {
  curl -fsS "$HARNESS/api/harness/stats" | python3 -c \
    "import sys,json; print(json.load(sys.stdin)['$1'])"
}

wait_dlq() {
  local target=$1 timeout=${2:-45}
  for _ in $(seq 1 "$timeout"); do
    local n
    n=$(make -s dlq-count 2>/dev/null || echo 0)
    [[ "${n:-0}" -ge "$target" ]] && return 0
    sleep 1
  done
  return 1
}

wait_index() {
  local type=$1 timeout=${2:-45}
  for _ in $(seq 1 "$timeout"); do
    local id
    id=$(curl -fsS "$REPLAY/api/replay/dlq?size=100&errorType=$type" | python3 -c "
import sys,json
rows=[r for r in json.load(sys.stdin) if r.get('errorType')=='$type']
print(rows[0]['messageId'] if rows else '')")
    [[ -n "$id" ]] && { echo "$id"; return 0; }
    sleep 1
  done
  return 1
}

# ---------- health ----------
step "1. Health check"
for url in $PRODUCER $HARNESS $REPLAY; do
  printf '%-40s ' "$url"
  curl -fsS "$url/actuator/health" | python3 -c "import sys,json;print(json.load(sys.stdin)['status'])"
done

# ---------- reset ----------
step "2. Reset harness + DLQ"
curl -fsS -X POST "$HARNESS/api/harness/exhaust?enabled=false" >/dev/null
curl -fsS -X POST "$HARNESS/api/harness/reset" >/dev/null
bash scripts/reset.sh --dlq-only >/dev/null
wait_replay
echo "  state cleared"

# ---------- valid trades ----------
step "3. Send 20 VALID trades"
curl -fsS -X POST "$PRODUCER/api/producer/run?count=20&seed=1&scenario=VALID" >/dev/null
wait_processed 20 45 || fail "harness did not process all 20 VALID trades"
curl -fsS "$HARNESS/api/harness/stats" | python3 -m json.tool
[[ "$(stat_value parsed)" -eq 20 ]] || fail "expected parsed=20, got $(stat_value parsed)"
[[ "$(stat_value parseFailures)" -eq 0 ]] || fail "expected parseFailures=0"
[[ "$(stat_value duplicatesIgnored)" -eq 0 ]] || fail "expected duplicatesIgnored=0"

# ---------- malformed → DLQ ----------
step "4. Send 5 MALFORMED → DLQ (no retry)"
curl -fsS -X POST "$HARNESS/api/harness/reset" >/dev/null
curl -fsS -X POST "$PRODUCER/api/producer/run?count=5&scenario=MALFORMED&seed=2" >/dev/null
wait_dlq 5 45 || fail "expected DLQ count 5"
DLQ=$(make -s dlq-count)
echo "  DLQ count: $DLQ"
[[ "$DLQ" -eq 5 ]] || fail "expected DLQ count 5, got $DLQ"

# ---------- malformed replay rejected ----------
step "5. Malformed replay → 422 NOT_REPLAYABLE"
PERM_ID=$(wait_index PERMANENT 30) || true
if [[ -z "${PERM_ID:-}" ]]; then echo "  ERROR: no PERMANENT entry indexed"; exit 1; fi
echo "  messageId: $PERM_ID"
HTTP=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$REPLAY/api/replay/$PERM_ID")
echo "  HTTP $HTTP"
[[ "$HTTP" == "422" ]] || fail "expected 422 NOT_REPLAYABLE, got $HTTP"

# ---------- forced transient failure ----------
step "6. Turn exhaust ON, send 5 SIMULATE_TIMEOUT (will fail 3× → DLQ)"
curl -fsS -X POST "$HARNESS/api/harness/reset" >/dev/null
curl -fsS -X POST "$HARNESS/api/harness/exhaust?enabled=true" >/dev/null
curl -fsS -X POST "$PRODUCER/api/producer/run?count=5&scenario=SIMULATE_TIMEOUT&seed=3" >/dev/null
echo "  waiting for retries to exhaust..."
wait_dlq 10 45 || fail "expected DLQ count 10"
DLQ=$(make -s dlq-count)
echo "  DLQ count: $DLQ"
[[ "$DLQ" -eq 10 ]] || fail "expected DLQ count 10, got $DLQ"

# ---------- replay path ----------
step "7. Turn exhaust OFF — replay one timed-out message"
curl -fsS -X POST "$HARNESS/api/harness/exhaust?enabled=false" >/dev/null
TRANS_ID=$(wait_index TRANSIENT 20) || true
if [[ -z "${TRANS_ID:-}" ]]; then echo "  ERROR: no TRANSIENT entry indexed"; exit 1; fi
echo "  messageId: $TRANS_ID"
REPLAY_JSON=$(curl -s -X POST "$REPLAY/api/replay/$TRANS_ID?replayedBy=demo")
echo "$REPLAY_JSON" | python3 -m json.tool
echo "$REPLAY_JSON" | python3 -c 'import sys,json; assert json.load(sys.stdin).get("replayId")' \
  || fail "replay was not published"
sleep 3

# ---------- re-replay rejected ----------
step "8. Replay same message immediately → 409 IN_FLIGHT"
OUT=$(curl -s -w $'\n%{http_code}' -X POST "$REPLAY/api/replay/$TRANS_ID")
HTTP=${OUT##*$'\n'}
BODY=${OUT%$'\n'*}
echo "$BODY"
echo "  HTTP $HTTP"
[[ "$HTTP" == "409" ]] || fail "expected 409 IN_FLIGHT, got $HTTP"

# ---------- audit trail ----------
step "9. Replay history"
curl -fsS "$REPLAY/api/replay/history?limit=10" | python3 -m json.tool

# ---------- final stats ----------
step "10. Final stats"
wait_parsed 1 30 || fail "replayed message was not parsed"
echo "── harness ──"; curl -fsS "$HARNESS/api/harness/stats" | python3 -m json.tool
echo "── dlq count ──"; make -s dlq-count

echo
echo "════════ demo complete ════════"
echo "Kafka UI: http://localhost:8089"
