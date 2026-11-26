# Docker Desktop on macOS does not always put its CLI on PATH; fall back to ~/.docker/bin.
DOCKER := $(shell command -v docker 2>/dev/null || echo $(HOME)/.docker/bin/docker)
ENV_FILE := $(wildcard infra/.env)
ENV_ARGS := $(if $(ENV_FILE),--env-file $(ENV_FILE),)
INFRA = $(DOCKER) compose $(ENV_ARGS) -f infra/docker-compose.yml

.PHONY: help up up-infra up-obs build down clean ps logs topics kafka-shell ui \
        producer-up producer-down harness-up harness-down harness-reset dlq-count \
        dlq-peek dlq-tail dlq-demo replay-up dlq-index replay-demo \
        demo demo-fast reset export-data install test \
        obs-up obs-down obs-ui load-test load-test-all

## Show this help
help:
	@awk 'BEGIN { FS=":"; desc="" } \
	  /^## / { desc=substr($$0,4); next } \
	  /^[a-zA-Z0-9_-]+:/ { \
	    name=$$1; gsub(/[ \t]+$$/, "", name); \
	    printf "  \033[36m%-15s\033[0m %s\n", name, desc; \
	    desc="" \
	  }' $(MAKEFILE_LIST)

## Full local stack: Kafka + UI + backend + producer + replay + optional harness
up:
	$(INFRA) --profile tools --profile harness up --build -d
	@echo ""
	@echo "  Backend         → http://localhost:8080/actuator/health/readiness"
	@echo "  Kafka UI        → http://localhost:8089"
	@echo "  Trade producer  → http://localhost:8090/actuator/health"
	@echo "  DLQ harness     → http://localhost:8091/actuator/health"
	@echo "  Replay service  → http://localhost:8085/actuator/health"
	@echo "  CouchDB         → http://localhost:5984/_utils"

## Kafka and Kafka UI only (for dev loops)
up-infra:
	$(INFRA) --profile tools up -d

## Rebuild the three service images
build:
	$(INFRA) --profile apps build

## Full stack + Prometheus + Grafana
up-obs:
	$(INFRA) --profile tools --profile harness --profile observability up -d
	@echo "  Prometheus → http://localhost:9090"
	@echo "  Grafana    → http://localhost:3001  (admin/admin)"

## Stop containers (volumes and data are kept)
down:
	$(INFRA) --profile tools --profile harness --profile observability down

## Stop containers and remove volumes (clean slate)
clean:
	$(INFRA) --profile apps --profile observability down -v

## Show container status
ps:
	$(INFRA) --profile tools --profile harness --profile observability ps

## Tail application logs
logs:
	$(INFRA) --profile tools --profile harness --profile observability logs -f --tail=100

## List Kafka topics
topics:
	$(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 --list | sort

## Open a shell inside the Kafka container
kafka-shell:
	$(DOCKER) exec -it capstone-kafka /bin/bash

## Print the Kafka UI URL
ui:
	@echo "Kafka UI → http://localhost:8089"

## Local dev: run a single service on host (needs `make up-infra` first)
producer-up:
	cd services/trade-producer && mvn -q spring-boot:run

## Stop a host-run producer
producer-down:
	@pkill -f 'trade-producer-1.0.0.jar' 2>/dev/null && echo "producer stopped" || echo "no producer process"

## Run the harness on the host
harness-up:
	cd services/dlq-harness && mvn -q spring-boot:run

## Stop a host-run harness
harness-down:
	@pkill -f 'dlq-harness-1.0.0.jar' 2>/dev/null && echo "harness stopped" || echo "no harness process"

## Clear harness idempotency + run counters without a restart
harness-reset:
	@curl -s -X POST http://localhost:8091/api/harness/reset; echo

## Run the replay service on the host
replay-up:
	cd services/replay-service && mvn -q spring-boot:run

## Count records currently in the DLQ
dlq-count:
	@earliest=$$($(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-get-offsets.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade --time -2 2>/dev/null | \
	  awk -F: '{s+=$$3} END {print s+0}'); \
	latest=$$($(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-get-offsets.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade --time -1 2>/dev/null | \
	  awk -F: '{s+=$$3} END {print s+0}'); \
	echo $$(( latest > earliest ? latest - earliest : 0 ))

## Show the last N DLQ records (default N=3)
dlq-peek:
	@$(DOCKER) exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade \
	  --from-beginning --max-messages $${N:-3} \
	  --property print.headers=true --property print.key=true \
	  --timeout-ms 10000 2>/dev/null || true

## Live-tail the DLQ
dlq-tail:
	$(DOCKER) exec -it capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic deadletter.trade \
	  --property print.headers=true --property print.key=true

## Full demo: send 5 malformed + 5 simulateTimeout records (host services)
dlq-demo:
	cd services/trade-producer && mvn -q spring-boot:run \
	  -Dspring-boot.run.arguments="--count=5 --scenario=MALFORMED --seed=1 --output-dir=./target/dlq-demo-data"
	cd services/trade-producer && mvn -q spring-boot:run \
	  -Dspring-boot.run.arguments="--count=5 --scenario=SIMULATE_TIMEOUT --seed=2 --output-dir=./target/dlq-demo-data"

## Show the DLQ index as seen by the replay service
dlq-index:
	@curl -s 'localhost:8085/api/replay/dlq?size=20' | python3 -m json.tool || true

## Print the Phase 6 replay demo steps
replay-demo:
	@echo "See docs/replay-demo.md. Short version:"
	@echo "  1. Start harness with exhaust:  mvn -q spring-boot:run -Dspring-boot.run.jvmArguments='-Dharness.exhaust=true'"
	@echo "  2. Start replay service:        make replay-up"
	@echo "  3. Send simulateTimeout batch:  (services/trade-producer) --count=5 --scenario=SIMULATE_TIMEOUT --seed=100"
	@echo "  4. Turn exhaust off:            curl -X POST 'localhost:8091/api/harness/exhaust?enabled=false'"
	@echo "  5. Replay:                      curl -X POST 'localhost:8085/api/replay/{messageId}'"
	@echo "  6. Wait 31s, replay again:      409 ALREADY_SUCCEEDED"

## Run PASS, FAIL, compliance review, AMEND and CANCEL through the backend pipeline
demo:
	python3 scripts/demo-pipeline.py

## Compatibility alias for the automated pipeline demo
demo-fast:
	python3 scripts/demo-pipeline.py

## Reset harness flags, DLQ, replay group, and generated data
reset:
	bash scripts/reset.sh

## Copy producer data files out of the container (tracked dataset is left untouched)
export-data:
	@mkdir -p services/trade-producer/data/export
	$(INFRA) cp trade-producer:/app/data/. services/trade-producer/data/export/
	@echo "  exported to services/trade-producer/data/export/"

## Local build / test (no Docker)
install:
	mvn -B -q clean install

## Run tests only
test:
	mvn -B test

## Start Prometheus + Grafana with the full stack
obs-up: up-obs

## Stop only Prometheus and Grafana
obs-down:
	$(INFRA) --profile observability stop prometheus grafana
	$(INFRA) --profile observability rm -f prometheus grafana

## Print the observability URLs
obs-ui:
	@echo "Prometheus → http://localhost:9090"
	@echo "Grafana    → http://localhost:3001  (admin/admin)"

## Phase 7 load test (see docs/phase-7-observability.md)
load-test:
	python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label valid

## Run all Phase 7 load-test scenarios
load-test-all:
	python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label valid
	python3 scripts/load-test.py --scenario VALID --count 500 --rate 50 --label duplicate --passes 2
	python3 scripts/load-test.py --scenario MALFORMED --count 20 --rate 20 --label malformed
	python3 scripts/load-test.py --scenario SIMULATE_TIMEOUT --count 60 --rate 20 --label timeout-retry --drain-timeout 90
