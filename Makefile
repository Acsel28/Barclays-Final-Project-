# Convenience wrappers. Assumes infra/docker-compose.yml lives at repo root.

# Docker Desktop on macOS does not always put its CLI on PATH; fall back to ~/.docker/bin.
DOCKER := $(shell command -v docker 2>/dev/null || echo $(HOME)/.docker/bin/docker)

INFRA = $(DOCKER) compose -f infra/docker-compose.yml

.PHONY: up down clean ps logs topics kafka-shell ui \
        harness-up harness-down dlq-count dlq-peek dlq-tail dlq-demo \
        replay-up dlq-index replay-demo

REPLAY_DIR = services/replay-service

## Start Kafka + Kafka UI + auto-create topics
up:
	$(INFRA) up -d
	@echo ""
	@echo "Kafka UI  ->  http://localhost:8089"
	@echo "Broker    ->  localhost:9092 (host) / kafka:29092 (containers)"

## Stop containers (keep data volume)
down:
	$(INFRA) down

## Stop containers AND wipe the Kafka data volume (clean slate)
clean:
	$(INFRA) down -v

## Show compose status
ps:
	$(INFRA) ps

## Tail logs
logs:
	$(INFRA) logs -f --tail=100

## List topics on the broker
topics:
	$(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 --list | sort

## Open a bash shell in the broker container
kafka-shell:
	$(DOCKER) exec -it capstone-kafka /bin/bash

## Convenience alias
ui:
	@echo "Open http://localhost:8089"

## Run the DLQ harness in the foreground (Ctrl+C to stop)
harness-up:
	cd services/dlq-harness && mvn -q spring-boot:run

## Stop a backgrounded harness JAR (foreground runs: just Ctrl+C)
harness-down:
	@pkill -f 'dlq-harness-1.0.0.jar' 2>/dev/null && echo "harness stopped" || echo "no harness process"

## Count records currently in the DLQ
dlq-count:
	@$(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-get-offsets.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade 2>/dev/null | \
	  awk -F: '{s+=$$3} END {print s+0}'

## Show last N DLQ records, payload + headers (default N=3)
dlq-peek:
	@$(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade \
	  --from-beginning --max-messages $${N:-3} \
	  --property print.headers=true --property print.key=true \
	  --timeout-ms 10000 2>/dev/null || true

## Live tail of the DLQ
dlq-tail:
	$(DOCKER) exec -it capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade \
	  --property print.headers=true --property print.key=true

## Full demo: send 5 malformed + 5 simulateTimeout records
dlq-demo:
	cd services/trade-producer && mvn -q spring-boot:run \
	  -Dspring-boot.run.arguments="--count=5 --scenario=MALFORMED --seed=1 --output-dir=./target/dlq-demo-data"
	cd services/trade-producer && mvn -q spring-boot:run \
	  -Dspring-boot.run.arguments="--count=5 --scenario=SIMULATE_TIMEOUT --seed=2 --output-dir=./target/dlq-demo-data"

## Run the replay service in the foreground (port 8085)
replay-up:
	cd $(REPLAY_DIR) && mvn -q spring-boot:run

## Show the DLQ index as seen by the replay service
dlq-index:
	@curl -s 'localhost:8085/api/replay/dlq?size=20' | python3 -m json.tool || true

## Print the Phase 6 replay demo steps (see docs/replay-demo.md)
replay-demo:
	@echo "See docs/replay-demo.md. Short version:"
	@echo "  1. Start harness with exhaust:  mvn -q spring-boot:run -Dspring-boot.run.jvmArguments='-Dharness.exhaust=true'"
	@echo "  2. Start replay service:        make replay-up"
	@echo "  3. Send simulateTimeout batch:  (services/trade-producer) --count=5 --scenario=SIMULATE_TIMEOUT --seed=100"
	@echo "  4. Turn exhaust off:            curl -X POST 'localhost:8091/api/harness/exhaust?enabled=false'"
	@echo "  5. Replay:                      curl -X POST 'localhost:8085/api/replay/{messageId}'"
	@echo "  6. Wait 31s, replay again:      409 ALREADY_SUCCEEDED"
