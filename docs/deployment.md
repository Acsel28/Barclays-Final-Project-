# Deployment — from a clean machine to a running demo

Target: **under 10 minutes** on a machine with Docker Desktop.

## Prerequisites

- Docker 24+ with Compose v2 (`docker compose version` should print `v2.x`)
- Java 21 (only if you want to run services or tests outside Docker)
- Make (macOS: `xcode-select --install`; Linux: `apt install make`)

macOS note: if `docker` isn't on PATH in a fresh shell, add
`export PATH="$HOME/.docker/bin:$PATH"` to `~/.zshrc`. The Makefile also falls
back to `$HOME/.docker/bin/docker`.

## One-command start

```bash
git clone <repo> capstone && cd capstone
cp infra/.env.example infra/.env     # optional; compose defaults work without it
make up
```

`make up` starts: Kafka, Kafka UI, CouchDB, trade-producer, dlq-harness,
replay-service. First run builds three images (~3–5 min); subsequent starts are
under 30 s.

Wait for green:

```bash
make ps
```

All `capstone-*` containers should show `Up` (or `healthy`); `capstone-kafka-init`
should show `Exited (0)`.

Then open:

- **Kafka UI** — http://localhost:8089
- **Producer** — http://localhost:8090/actuator/health
- **Harness** — http://localhost:8091/actuator/health
- **Replay** — http://localhost:8085/actuator/health
- **CouchDB** — http://localhost:5984/_utils

`make help` lists every target.

## Running the demo

```bash
make demo
```

Runs a paced walkthrough (10 labeled steps, ~60 s total): valid trades,
malformed → DLQ, replay rejection, forced retry exhaustion, replay recovery,
audit trail. For a quick CI-style verification:

```bash
make demo-fast
```

The demo is idempotent: it clears the harness flags/counters and purges the DLQ
first, and it resets the harness between deterministic messageId batches so
records can be reprocessed safely.

## Adding observability

```bash
make up-obs
```

Starts the full stack plus Prometheus at http://localhost:9090 and Grafana at
http://localhost:3001 (admin/admin). Grafana auto-provisions the
`Trade Pipeline (Phase 7)` dashboard; no manual import needed.

To stop only Prometheus/Grafana while keeping the apps running:

```bash
make obs-down
```

## Common operations

| Task | Command |
|---|---|
| Infra only (Kafka + UI), for local dev | `make up-infra` |
| Run a single service on host (dev) | `make producer-up` / `make harness-up` / `make replay-up` |
| Tail all logs | `make logs` |
| List topics | `make topics` |
| Count retained DLQ records | `make dlq-count` |
| Peek at DLQ records | `make dlq-peek` |
| Live DLQ tail | `make dlq-tail` |
| Reset state (keeps containers up) | `make reset` |
| Full tear-down | `make down` |
| Nuke everything (volumes + state) | `make clean` |
| Copy produced data to host (`data/export/`) | `make export-data` |
| Build/test everything locally | `make install` / `make test` |

## Ports

| Port | Service |
|---|---|
| 9092 | Kafka (host) |
| 8089 | Kafka UI |
| 8090 | trade-producer |
| 8091 | dlq-harness |
| 8085 | replay-service |
| 5984 | CouchDB (M5) |
| 9090 | Prometheus |
| 3001 | Grafana |
| 3000 | *reserved* for M6 frontend |
| 8080 | *reserved* for M3 |

## CI

`.github/workflows/ci.yml` runs `mvn -B install` at the repo root on every push
and every PR. The root `pom.xml` aggregator builds the
shared library first, then all three services, and runs all 21 tests. Test
reports are uploaded as a workflow artifact.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `make up` hangs on kafka healthcheck | Port 9092 already in use. `lsof -i :9092`, kill the process |
| `capstone-kafka-init` exits 1 | `docker logs capstone-kafka-init`. Almost always a broker-not-ready race — `docker restart capstone-kafka-init` |
| Producer can't reach Kafka | Inside compose network, use `kafka:29092`, not `localhost:9092`. Compose sets this via `KAFKA_BOOTSTRAP` |
| `make reset` doesn't empty DLQ | The script tries retention truncation first, then deletes/recreates the topic and restarts replay-service. Give it ~30 s |
| `permission denied` in `data/` | The container runs as user `app` (uid 1000). If the data dir is root-owned, `sudo chown -R 1000:1000 services/trade-producer/data` |
| Images seem stale after code changes | `make down && make build` (or `docker compose -f infra/docker-compose.yml build`) |
| Anything goes wrong | `make clean && make up` — a few minutes from zero |

## Known limitations

1. **Images built from source on each machine.** No registry, no versioned image
   tags beyond the `:1.0.0` labels in compose. Deliberate — capstone scope, no
   external dependency.
2. **Single-broker Kafka.** Design assumes RF=1 for the demo; the production
   target is RF=3 with `min.insync.replicas=2` (contract §2).
3. **No production secrets management.** `.env` is committed as
   `.env.example`; real values are dev-only.
4. **`make reset` is not instantaneous.** It first tries Kafka topic retention,
   then falls back to delete + recreate of `deadletter.trade` when the active
   segment will not roll. Replay-service is stopped while its consumer group is
   reset, then started again.
5. **M5/M6 services are not in compose yet.** Their ports and compose patterns
   are documented so they can be added without restructuring.
