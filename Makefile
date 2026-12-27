.PHONY: up demo-build demo-up demo-down demo-logs chaos-up telemetry-up telemetry-down bench down down-clean migrate-up migrate-down migrate-consumer-up migrate-consumer-down test test-unit test-integration test-all test-event test-outbox test-relay test-consumer test-chaos chaos-naive chaos-outbox seed-outbox run-relay run-consumer build clean

# Infrastructure
COMPOSE_FILE := deployments/docker-compose.yml
DB_URL := postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable
CONSUMER_DB_URL := postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable&x-migrations-table=consumer_schema_migrations
KAFKA_BROKERS ?= localhost:9092
KAFKA_TOPIC ?= order-events
OUTBOX_MIGRATIONS_PATH := pkg/outbox/migrations
CONSUMER_MIGRATIONS_PATH := pkg/consumer/migrations
RACE ?= -race

## Start core infrastructure (PostgreSQL + Apache Kafka KRaft)
up:
	docker compose -f $(COMPOSE_FILE) up -d --wait postgres kafka

## Build all demo service images sequentially (prevents multi-service buildx RAM spikes)
demo-build:
	docker compose -f $(COMPOSE_FILE) build order-service
	docker compose -f $(COMPOSE_FILE) build shipping-service
	docker compose -f $(COMPOSE_FILE) build naive-service

## Build and start full 5-container demo stack (infra + order-service + shipping-service + naive-service)
demo-up: demo-build
	docker compose -f $(COMPOSE_FILE) up -d --wait

## Stop the full 5-container demo stack and remove volumes
demo-down:
	docker compose -f $(COMPOSE_FILE) down -v

## Tail logs of the demo application containers
demo-logs:
	docker compose -f $(COMPOSE_FILE) logs -f order-service shipping-service naive-service

## Start infrastructure with Toxiproxy chaos proxy enabled
chaos-up:
	docker compose -f $(COMPOSE_FILE) --profile chaos up -d --wait postgres kafka toxiproxy

## Start full demo stack with Prometheus, Grafana, and Jaeger observability enabled
telemetry-up: demo-build
	OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4317 docker compose -f $(COMPOSE_FILE) --profile telemetry up -d --wait

## Tear down the telemetry stack and clean ephemeral volumes
telemetry-down:
	docker compose -f $(COMPOSE_FILE) --profile telemetry down -v

## Stop infrastructure
down:
	docker compose -f $(COMPOSE_FILE) down

## Stop infrastructure and remove volumes
down-clean:
	docker compose -f $(COMPOSE_FILE) down -v

## Run outbox database migrations (up)
migrate-up:
	migrate -path $(OUTBOX_MIGRATIONS_PATH) -database "$(DB_URL)" up

## Roll back outbox database migrations
migrate-down:
	migrate -path $(OUTBOX_MIGRATIONS_PATH) -database "$(DB_URL)" down -all

## Run consumer idempotency migrations (up) using isolated migration tracking table
migrate-consumer-up:
	migrate -path $(CONSUMER_MIGRATIONS_PATH) -database "$(CONSUMER_DB_URL)" up

## Roll back consumer idempotency migrations
migrate-consumer-down:
	migrate -path $(CONSUMER_MIGRATIONS_PATH) -database "$(CONSUMER_DB_URL)" down -all

## Run unit tests (fast, no Docker required)
test:
	go test -v $(RACE) -count=1 ./...
	cd apps && go test -v $(RACE) -count=1 ./...

## Run unit tests explicitly
test-unit:
	go test -v $(RACE) -count=1 ./...
	cd apps && go test -v $(RACE) -count=1 ./...

## Run integration tests (requires Docker / Testcontainers; -p 1 avoids parallel container resource spikes; excludes benchmarks)
test-integration:
	@cd apps && list="$$(go list -tags=integration ./...)" && pkgs="$$(printf '%s\n' "$$list" | grep -v '/benchmarks$$')" && test -n "$$pkgs" && go test -v $(RACE) -tags=integration -p 1 -count=1 $$pkgs

## Run all tests (unit + integration; excludes benchmarks)
test-all:
	go test -v $(RACE) -count=1 ./...
	@cd apps && list="$$(go list -tags=integration ./...)" && pkgs="$$(printf '%s\n' "$$list" | grep -v '/benchmarks$$')" && test -n "$$pkgs" && go test -v $(RACE) -tags=integration -p 1 -count=1 $$pkgs

## Run event package tests only
test-event:
	go test -v $(RACE) -count=1 ./pkg/event/...

## Run outbox package unit and integration tests
test-outbox:
	go test -v $(RACE) -count=1 ./pkg/outbox/...
	cd apps && go test -v $(RACE) -tags=integration -count=1 ./integration/outbox/...

## Run relay package unit and integration tests
test-relay:
	go test -v $(RACE) -count=1 ./pkg/relay/...
	cd apps && go test -v $(RACE) -tags=integration -count=1 ./integration/relay/...

## Run consumer package unit and integration tests
test-consumer:
	go test -v $(RACE) -count=1 ./pkg/consumer/...
	cd apps && go test -v $(RACE) -tags=integration -count=1 ./integration/consumer/...

## Run full chaos testing suite (unit + integration scenarios)
test-chaos:
	cd apps && go test -v $(RACE) -tags=integration -p 1 -count=1 ./chaos/...

## Run naive dual-write chaos tests and print consistency report
chaos-naive:
	cd apps && go test -v $(RACE) -tags=integration -count=1 ./chaos/scenarios -run '_Naive$$'

## Run DualGuard outbox chaos tests and print consistency report
chaos-outbox:
	cd apps && go test -v $(RACE) -tags=integration -count=1 ./chaos/scenarios -run '_Outbox$$'

## Seed synthetic PENDING events into outbox_events
seed-outbox:
	cd apps && go run ./scripts/seed_outbox.go --db="$(DB_URL)" --count=50

## Start the outbox relay daemon
run-relay:
	cd apps && go run ./cmd/relay/main.go --db="$(DB_URL)" --brokers="$(KAFKA_BROKERS)" --topic="$(KAFKA_TOPIC)"

## Start the idempotent test consumer
run-consumer:
	cd apps && go run ./scripts/test-consumer --db="$(DB_URL)" --brokers="$(KAFKA_BROKERS)" --topic="$(KAFKA_TOPIC)"

## Run containerized throughput and latency benchmarks
bench:
	cd apps && go test -tags=integration -run=^$$ -bench=. -benchtime=10s -v ./benchmarks/...

## Build all packages and binaries
build:
	go build ./...
	cd apps && go build ./...

## Clean build artifacts
clean:
	go clean ./...
	cd apps && go clean ./...
