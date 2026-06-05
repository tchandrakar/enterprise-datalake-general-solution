# =========================================================
#  Datalake POC — Makefile
#  Thin convenience over docker compose + kafka/trino/psql clients.
# =========================================================

SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

COMPOSE      ?= docker compose
ENV_FILE     ?= .env
PROJECT      ?= lakehouse-poc

# Topic + sample-data defaults — overridable from the command line.
TOPIC         ?= ingest.events.nppes
SAMPLE_FILE   ?= landing/nppes/endpoint_pfile_20050523-20260510.csv

# Used by `psql` / `trino-cli` targets.
PG_DB         ?= control_plane
PG_USER       ?= control_plane
TRINO_CATALOG ?= lakehouse
TRINO_SCHEMA  ?= bronze

# ---------------------------------------------------------
#  Help
# ---------------------------------------------------------
.PHONY: help
help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} \
		/^[a-zA-Z0-9_.-]+:.*?##/ { printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2 }' \
		$(MAKEFILE_LIST)

# ---------------------------------------------------------
#  Lifecycle
# ---------------------------------------------------------
.PHONY: env
env: ## Ensure .env exists (copies from .env.example if missing)
	@if [ ! -f "$(ENV_FILE)" ]; then \
		echo "Creating $(ENV_FILE) from .env.example"; \
		cp .env.example "$(ENV_FILE)"; \
	else \
		echo "$(ENV_FILE) already exists."; \
	fi

.PHONY: up
up: env ## Start the full stack (detached)
	$(COMPOSE) up -d
	@echo
	@echo "Bringing up — give it ~60 s for everything to go healthy."
	@echo "  MinIO console:    http://localhost:$${MINIO_CONSOLE_PORT:-29001}"
	@echo "  Kafka UI:         http://localhost:$${KAFKA_UI_PORT:-28089}"
	@echo "  Spark Master UI:  http://localhost:$${SPARK_MASTER_UI_PORT:-28080}"
	@echo "  Spark History:    http://localhost:$${SPARK_HISTORY_UI_PORT:-28084}"
	@echo "  Trino:            http://localhost:$${TRINO_PORT:-28085}"
	@echo "  Control-plane:    http://localhost:$${CONTROL_PLANE_PORT:-28086}"
	@echo "  Pipeline UI:      http://localhost:$${UI_PORT:-5273}"

.PHONY: start
start: env ## ⭐ ONE COMMAND: start everything locally (Docker infra + Spark apps + host control-plane-api + Vite UI)
	@./scripts/start-all.sh

.PHONY: stop
stop: ## Stop everything started by `make start` (containers + host control-plane + UI)
	-@pkill -f "control-plane-api.jar" >/dev/null 2>&1 || true
	-@pkill -f "[v]ite" >/dev/null 2>&1 || true
	@$(COMPOSE) down
	@echo "Stopped: control-plane-api, Vite UI, and all containers."

.PHONY: up-dev
up-dev: env ## Start stack + jupyter (--profile dev)
	$(COMPOSE) --profile dev up -d

.PHONY: down
down: ## Stop the stack (keep volumes)
	$(COMPOSE) down

.PHONY: nuke
nuke: ## Stop the stack AND drop every volume (DANGEROUS — wipes warehouse)
	$(COMPOSE) down -v --remove-orphans

.PHONY: restart
restart: ## Restart everything
	$(COMPOSE) restart

.PHONY: ps
ps: ## Show service status
	$(COMPOSE) ps

.PHONY: logs
logs: ## Tail logs for all services (Ctrl-C to exit)
	$(COMPOSE) logs -f --tail=200

.PHONY: logs-%
logs-%: ## Tail logs for a single service, e.g. `make logs-kafka`
	$(COMPOSE) logs -f --tail=200 $*

# ---------------------------------------------------------
#  Builds
# ---------------------------------------------------------
.PHONY: build
build: ## Rebuild all locally-built service images
	$(COMPOSE) build --pull

.PHONY: build-%
build-%: ## Rebuild a single service, e.g. `make build-producer-svc`
	$(COMPOSE) build --pull $*

# ---------------------------------------------------------
#  Data helpers
# ---------------------------------------------------------
.PHONY: init-data
init-data: ## Copy a sample CSV into landing/incoming so producer-svc picks it up
	@mkdir -p landing/incoming
	@if [ ! -f "$(SAMPLE_FILE)" ]; then \
		echo "Sample file '$(SAMPLE_FILE)' not found. Set SAMPLE_FILE=... on the command line."; \
		exit 1; \
	fi
	@cp -v "$(SAMPLE_FILE)" "landing/incoming/$$(basename $(SAMPLE_FILE))"
	@echo "Drop landed in landing/incoming/. producer-svc should pick it up within ~2 s."

.PHONY: tail-landing
tail-landing: ## Watch landing/incoming for new drops
	@watch -n 1 'ls -lh landing/incoming/ landing/_processed/ 2>/dev/null'

# ---------------------------------------------------------
#  Service shells
# ---------------------------------------------------------
.PHONY: psql
psql: ## Open psql against control_plane DB (override: PG_DB=iceberg_catalog)
	$(COMPOSE) exec -e PGPASSWORD=$${POSTGRES_SUPERUSER_PASSWORD:-postgres_super_change_me} \
		postgres psql -h localhost -U $${POSTGRES_SUPERUSER:-postgres} -d $(PG_DB)

.PHONY: trino-cli
trino-cli: ## Open the Trino CLI against the lakehouse catalog
	$(COMPOSE) exec trino trino \
		--server http://localhost:8085 \
		--catalog $(TRINO_CATALOG) \
		--schema $(TRINO_SCHEMA) \
		--user admin

.PHONY: kafka-console
kafka-console: ## Tail a Kafka topic from the beginning (TOPIC=ingest.events.nppes)
	$(COMPOSE) exec kafka kafka-console-consumer \
		--bootstrap-server kafka:29092 \
		--topic $(TOPIC) \
		--from-beginning \
		--property print.key=true \
		--property print.headers=true

.PHONY: kafka-topics
kafka-topics: ## List Kafka topics
	$(COMPOSE) exec kafka kafka-topics --bootstrap-server kafka:29092 --list

.PHONY: minio-shell
minio-shell: ## mc shell with the lake alias preconfigured
	$(COMPOSE) run --rm minio-init sh -lc \
		'mc alias set lake http://minio:9000 "$$MINIO_ROOT_USER" "$$MINIO_ROOT_PASSWORD" && /bin/sh'

# ---------------------------------------------------------
#  Health
# ---------------------------------------------------------
.PHONY: health
health: ## Quick health probe of every public endpoint
	@echo "MinIO:        $$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${MINIO_API_PORT:-9000}/minio/health/live || echo down)"
	@echo "Kafka UI:     $$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${KAFKA_UI_PORT:-8089}/ || echo down)"
	@echo "Spark Master: $$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${SPARK_MASTER_UI_PORT:-8080}/ || echo down)"
	@echo "Trino:        $$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${TRINO_PORT:-8085}/v1/info || echo down)"
	@echo "Producer:     $$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${PRODUCER_PORT:-8090}/actuator/health || echo down)"
	@echo "Control-plane:$$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${CONTROL_PLANE_PORT:-8086}/actuator/health || echo down)"
	@echo "UI:           $$(curl -sf -o /dev/null -w '%{http_code}' http://localhost:$${UI_PORT:-5273}/ || echo down)"
