.PHONY: up down down-clean migrate-up migrate-down test test-unit test-integration test-all test-event test-outbox build clean

# Infrastructure
COMPOSE_FILE := deployments/docker-compose.yml
DB_URL := postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable
MIGRATIONS_PATH := pkg/outbox/migrations
RACE ?= -race

## Start infrastructure (PostgreSQL)
up:
	docker compose -f $(COMPOSE_FILE) up -d

## Stop infrastructure
down:
	docker compose -f $(COMPOSE_FILE) down

## Stop infrastructure and remove volumes
down-clean:
	docker compose -f $(COMPOSE_FILE) down -v

## Run database migrations (up)
migrate-up:
	migrate -path $(MIGRATIONS_PATH) -database "$(DB_URL)" up

## Roll back database migrations
migrate-down:
	migrate -path $(MIGRATIONS_PATH) -database "$(DB_URL)" down -all

## Run unit tests (fast, no Docker required)
test:
	go test -v $(RACE) -count=1 ./...

## Run unit tests explicitly
test-unit:
	go test -v $(RACE) -count=1 ./...

## Run integration tests (requires Docker / Testcontainers)
test-integration:
	go test -v $(RACE) -tags=integration -count=1 ./...

## Run all tests (unit + integration)
test-all:
	go test -v $(RACE) -tags=integration -count=1 ./...

## Run event package tests only
test-event:
	go test -v $(RACE) -count=1 ./pkg/event/...

## Run outbox package integration tests only
test-outbox:
	go test -v $(RACE) -tags=integration -count=1 ./pkg/outbox/...

## Build all packages
build:
	go build ./...

## Clean build artifacts
clean:
	go clean ./...
