#!/bin/bash
# Idempotent topic creation for the capstone platform.
# Matches docs/event-contract.md v1.0 §2 (10 topics).
# Retention values in ms:
#   7d  = 604800000
#   14d = 1209600000
#   30d = 2592000000
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:29092}"
KT="/opt/kafka/bin/kafka-topics.sh"
PARTITIONS="${PARTITIONS:-3}"

echo "Waiting for broker at ${BOOTSTRAP} ..."
until "$KT" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; do
  echo "  not ready, sleeping 2s"
  sleep 2
done
echo "Broker is ready."

SEVEN_D=604800000
FOURTEEN_D=1209600000
THIRTY_D=2592000000

create_topic() {
  local name=$1
  local retention_ms=$2
  echo "  -> ${name}  (partitions=${PARTITIONS}, retention=${retention_ms}ms)"
  "$KT" --bootstrap-server "$BOOTSTRAP" \
        --create --if-not-exists \
        --topic "$name" \
        --partitions "$PARTITIONS" \
        --replication-factor 1 \
        --config "retention.ms=${retention_ms}"
}

echo "Creating topics ..."
create_topic trade.raw                  $SEVEN_D
create_topic trade.accepted             $SEVEN_D
create_topic trade.enriched             $SEVEN_D
create_topic stp.validated              $SEVEN_D
create_topic confirmation.generated     $SEVEN_D
create_topic exception.created          $FOURTEEN_D
create_topic exception.classified       $FOURTEEN_D
create_topic workitem.linked            $FOURTEEN_D
create_topic manual.review.required     $FOURTEEN_D
create_topic deadletter.trade           $THIRTY_D

echo
echo "Topics now on the broker:"
"$KT" --bootstrap-server "$BOOTSTRAP" --list | sort

echo
echo "All 10 topics are present. kafka-init exiting."
