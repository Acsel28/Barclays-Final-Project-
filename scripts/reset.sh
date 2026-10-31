#!/usr/bin/env bash
# Reset state without tearing down the whole stack.
# Usage:
#   bash scripts/reset.sh              full reset
#   bash scripts/reset.sh --dlq-only   only purge deadletter.trade + restart replay consumer
set -euo pipefail

DOCKER="${DOCKER:-$(command -v docker 2>/dev/null || echo "$HOME/.docker/bin/docker")}"
BOOTSTRAP="localhost:9092"
KAFKA="capstone-kafka"
KT="/opt/kafka/bin/kafka-topics.sh"
KC="/opt/kafka/bin/kafka-configs.sh"
KO="/opt/kafka/bin/kafka-get-offsets.sh"

DLQ_ONLY=false
[[ "${1:-}" == "--dlq-only" ]] && DLQ_ONLY=true

dlq_count() {
  local earliest latest
  earliest=$("$DOCKER" exec "$KAFKA" "$KO" --bootstrap-server "$BOOTSTRAP" \
    --topic deadletter.trade --time -2 2>/dev/null | awk -F: '{s+=$3} END {print s+0}')
  latest=$("$DOCKER" exec "$KAFKA" "$KO" --bootstrap-server "$BOOTSTRAP" \
    --topic deadletter.trade --time -1 2>/dev/null | awk -F: '{s+=$3} END {print s+0}')
  echo $(( ${earliest:-0} < ${latest:-0} ? ${latest:-0} - ${earliest:-0} : 0 ))
}

topic_exists() {
  "$DOCKER" exec "$KAFKA" "$KT" --bootstrap-server "$BOOTSTRAP" --list 2>/dev/null \
    | grep -qx 'deadletter.trade'
}

if [[ "$DLQ_ONLY" == "false" ]]; then
  echo "→ resetting harness idempotency (if running)"
  curl -s -X POST http://localhost:8091/api/harness/exhaust?enabled=false >/dev/null \
    || echo "  (harness not running)"
  curl -s -X POST http://localhost:8091/api/harness/reset >/dev/null || echo "  (harness not running)"
fi

if ! topic_exists; then
  echo "→ deadletter.trade missing; creating it"
  "$DOCKER" exec "$KAFKA" "$KT" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic deadletter.trade \
    --partitions 3 --replication-factor 1 \
    --config retention.ms=2592000000 >/dev/null
fi

echo "→ purging deadletter.trade"
"$DOCKER" exec "$KAFKA" "$KC" --bootstrap-server "$BOOTSTRAP" \
  --entity-type topics --entity-name deadletter.trade \
  --alter --add-config 'retention.ms=1000,segment.ms=1000' >/dev/null 2>&1 || true

# Retention cannot delete the active segment until it rolls. Poll briefly, then
# fall back to delete + recreate (reliable, and resets offsets to zero).
for _ in $(seq 1 8); do
  [[ "$(dlq_count)" -eq 0 ]] && break
  sleep 2
done

if [[ "$(dlq_count)" -ne 0 ]]; then
  echo "  retention did not truncate active segments; recreating the topic"
  "$DOCKER" exec "$KAFKA" "$KT" --bootstrap-server "$BOOTSTRAP" \
    --delete --topic deadletter.trade >/dev/null 2>&1 || true
  for _ in $(seq 1 15); do
    topic_exists || break
    sleep 1
  done
  "$DOCKER" exec "$KAFKA" "$KT" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic deadletter.trade \
    --partitions 3 --replication-factor 1 \
    --config retention.ms=2592000000 >/dev/null
else
  "$DOCKER" exec "$KAFKA" "$KC" --bootstrap-server "$BOOTSTRAP" \
    --entity-type topics --entity-name deadletter.trade \
    --alter --add-config 'retention.ms=2592000000' --delete-config 'segment.ms' >/dev/null
fi
echo "  deadletter.trade cleared (count=$(dlq_count))"

echo "→ resetting replay-service consumer group (forces re-index from earliest)"
# The group cannot be deleted while the consumer is an active member.
"$DOCKER" stop capstone-replay-service >/dev/null 2>&1 || true
for _ in $(seq 1 10); do
  "$DOCKER" exec "$KAFKA" /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --delete --group replay-group >/dev/null 2>&1 && break
  sleep 1
done
"$DOCKER" start capstone-replay-service >/dev/null 2>&1 || echo "  (replay-service not running)"

for _ in $(seq 1 30); do
  curl -fsS http://localhost:8085/actuator/health >/dev/null 2>&1 && break
  sleep 1
done

if [[ "$DLQ_ONLY" == "false" ]]; then
  echo "→ clearing generated local data files (tracked dataset is preserved)"
  if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    for f in services/trade-producer/data/*.jsonl services/trade-producer/data/*.csv; do
      [[ -e "$f" ]] || continue
      if ! git ls-files --error-unmatch "$f" >/dev/null 2>&1; then
        rm -f "$f"
      fi
    done
  else
    echo "  (not a git checkout; skipping data cleanup)"
  fi
fi

echo "✓ reset complete"
