# Convenience wrappers. Assumes infra/docker-compose.yml lives at repo root.

INFRA = docker compose -f infra/docker-compose.yml

.PHONY: up down clean ps logs topics kafka-shell ui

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
	docker exec capstone-kafka /opt/kafka/bin/kafka-topics.sh \
	  --bootstrap-server localhost:9092 --list | sort

## Open a bash shell in the broker container
kafka-shell:
	docker exec -it capstone-kafka /bin/bash

## Convenience alias
ui:
	@echo "Open http://localhost:8089"
