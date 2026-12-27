# DualGuard Standalone Relay Sidecar (`apps/cmd/relay`)

Non-Go services (Python, Node.js, Java, Rust, etc.)—or Go services that prefer decoupling background polling from request-serving binaries—can stage events directly into PostgreSQL `outbox_events` and run `apps/cmd/relay` as a standalone daemon or container.

---

## 1. Running the Sidecar

### Pre-Built Container Image (Tagged Releases)
Once a release tag (such as `v0.1.0`) is published, `.github/workflows/release.yml` publishes multi-arch (`linux/amd64`, `linux/arm64`) non-root images to GHCR:

```bash
docker run --rm \
  -e DATABASE_URL="postgres://postgres:postgres@host.docker.internal:5432/dualguard?sslmode=disable" \
  -e KAFKA_BROKERS="host.docker.internal:9092" \
  -e KAFKA_TOPIC="orders.placed" \
  -e ENSURE_SCHEMA="true" \
  -p 9091:9091 \
  ghcr.io/ayush4958/dualguard-relay:v0.1.0
```

### Build Locally From Source (Requires Go `1.26.0+` or Docker)

```bash
# Binary (from apps/ module)
(cd apps && go build -o ../dualguard-relay ./cmd/relay)

# Container image (TARGET_PKG is relative to /src/apps inside deployments/Dockerfile)
docker build -f deployments/Dockerfile --build-arg TARGET_PKG=cmd/relay -t dualguard-relay:dev .
```

---

## 2. Database Contract (`outbox_events`)

Run migrations before starting your producer service:
- Either apply all files in `pkg/outbox/migrations/*.sql` (`000001` → `000002` → `000003`) using `golang-migrate`, Flyway, or Liquibase, **or**
- Pass `--ensure-schema` (`ENSURE_SCHEMA=true`) to `dualguard-relay` to idempotently create/upgrade the table and partial indexes on startup.

Inside your application's local ACID PostgreSQL transaction (`BEGIN ... COMMIT`), insert your business rows **and** one `outbox_events` row:

| Column | SQL Type | Required When Inserting | Producer Value / Contract |
|---|---|---|---|
| `id` | `UUID` (PK) | **Yes** | Unique event UUID; **UUIDv7** strongly recommended for append-only index locality |
| `aggregate_type` | `VARCHAR(255)` | **Yes** | Entity category (e.g., `"Order"`), non-blank |
| `aggregate_id` | `VARCHAR(255)` | **Yes** | Entity ID (e.g., `"ord-123"`); also used as the Kafka partition key |
| `event_type` | `VARCHAR(255)` | **Yes** | Domain event name (e.g., `"OrderPlaced"`), non-blank |
| `payload` | `JSONB` | **Yes** | Valid JSON object/array/value (`json.RawMessage` wire contract—not arbitrary binary) |
| `headers` | `JSONB` | Optional (default `'{}'::jsonb`) | Flat JSON string-to-string map; include `"traceparent"` for W3C tracing into Kafka |
| `status` | `VARCHAR(32)` | Default `'PENDING'` | **Leave `'PENDING'`** (relay transitions `'IN_FLIGHT'` → `'PUBLISHED'` / `'FAILED'`) |
| `retry_count` | `INT` | Default `0` | **Leave `0`** |
| `last_error` | `TEXT` | Default `NULL` | Managed by relay on publish failures |
| `created_at` | `TIMESTAMPTZ` | Default `NOW()` | Event creation timestamp |
| `published_at` | `TIMESTAMPTZ` | Default `NULL` | Set by relay when Kafka ACKs (`RequireAll`) |
| `claimed_at` | `TIMESTAMPTZ` | Default `NULL` | Managed by relay while `status = 'IN_FLIGHT'` |
| `claim_token` | `UUID` | Default `NULL` | Fencing token managed by relay (prevents zombie workers overwriting active/finished rows) |
| `next_retry_at` | `TIMESTAMPTZ` | Default `NOW()` | Eligible poll time; updated by relay with exponential backoff + jitter on retry |

### Example Non-Go Producer SQL

```sql
BEGIN;

INSERT INTO orders (id, customer_id, amount)
VALUES ('ord-123', 'cust-45', 149.50);

INSERT INTO outbox_events (
    id, aggregate_type, aggregate_id, event_type, payload, headers
) VALUES (
    $1::uuid,                       -- UUIDv7 generated in your service
    'Order',
    'ord-123',
    'OrderPlaced',
    '{"order_id":"ord-123","amount":149.50}'::jsonb,
    '{"source":"checkout-api","traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}'::jsonb
);

COMMIT;
```

---

## 3. Kafka Wire Output Format

> [!IMPORTANT]
> `dualguard-relay` sets **`AllowAutoTopicCreation = false`** by default so typoed topic names fail loudly instead of silently creating under-replicated broker topics. Pre-create your destination Kafka topic (or pass `--auto-create-topic` / `KAFKA_AUTO_CREATE_TOPIC=true` in local dev).

For each claimed row, `dualguard-relay` produces one Kafka record to `--topic`:
- **Partition Key:** UTF-8 bytes of `aggregate_id` (hashed via `kafka.Hash`)
- **Message Value (JSON Envelope with unencoded JSON `payload`, no base64):**
  ```json
  {
    "id": "0194b8c2-1d7a-7000-8000-123456789abc",
    "aggregate_type": "Order",
    "aggregate_id": "ord-123",
    "event_type": "OrderPlaced",
    "payload": { "order_id": "ord-123", "amount": 149.50 },
    "headers": { "source": "checkout-api", "traceparent": "00-..." },
    "created_at": "2026-12-27T12:00:00Z"
  }
  ```
- **Kafka Headers:** All key-value pairs from `headers` (sorted), plus authoritative `x-event-id`, `x-event-type`, `x-aggregate-type`, and `x-aggregate-id` headers.

---

## 4. Configuration Reference (`apps/cmd/relay`)

| Flag | Environment Variable | Default | Purpose |
|---|---|---|---|
| `--db` | `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/dualguard?sslmode=disable` | PostgreSQL connection string |
| `--brokers` | `KAFKA_BROKERS` | `localhost:9092` | Comma-separated Kafka bootstrap servers |
| `--topic` | `KAFKA_TOPIC` | `order-events` | Target Kafka topic |
| `--table` | `OUTBOX_TABLE` | `outbox_events` | Outbox table name (optionally `schema.table`) |
| `--ensure-schema` | `ENSURE_SCHEMA` | `false` | Idempotently create/upgrade outbox table & indexes at startup |
| `--workers` | `WORKER_COUNT` | `4` | Concurrent `SKIP LOCKED` polling goroutines |
| `--batch-size` | `BATCH_SIZE` | `100` | Max rows claimed per worker poll batch |
| `--poll-interval` | `POLL_INTERVAL` | `100ms` | Idle sleep between empty polls |
| `--claim-timeout` | `CLAIM_TIMEOUT` | `30s` | Lease timeout before stale `IN_FLIGHT` rows are reclaimed |
| `--publish-timeout` | `RELAY_PUBLISH_TIMEOUT` | `10s` | Per-batch Kafka `WriteMessages` timeout |
| `--max-retries` | `RELAY_MAX_RETRIES` | `10` | Attempts before marking a row `FAILED` |
| `--base-backoff` | `RELAY_BASE_BACKOFF` | `500ms` | Initial exponential retry backoff |
| `--max-backoff` | `RELAY_MAX_BACKOFF` | `30s` | Maximum retry backoff cap |
| `--retention` | `RETENTION_TIME` | `24h` | How long `PUBLISHED` rows stay before bounded deletion |
| `--strict-ordering` | `STRICT_ORDERING` | `false` | Gate claiming so an aggregate's earlier pending/in-flight row blocks newer ones |
| `--auto-create-topic` | `KAFKA_AUTO_CREATE_TOPIC` | `false` | Permit Kafka broker auto-topic creation |
| `--kafka-tls` | `KAFKA_TLS` | `false` | Enable TLS (>= TLS 1.2) on Kafka transport |
| `--kafka-sasl-mechanism` | `KAFKA_SASL_MECHANISM` | `""` | SASL mechanism: `PLAIN`, `SCRAM-SHA-256`, or `SCRAM-SHA-512` |
| `--kafka-sasl-user` | `KAFKA_SASL_USER` | `""` | Kafka SASL username |
| `--kafka-sasl-pass` | `KAFKA_SASL_PASS` | `""` | Kafka SASL password |
| `--metrics-addr` | `METRICS_ADDR` | `:9091` | HTTP bind for `GET /metrics` and `GET /healthz` (empty disables) |
| `--version` | — | `false` | Print relay binary version and exit |

Operational endpoints (when `--metrics-addr` is non-empty):
- `GET /healthz` — pings PostgreSQL (`200 ok` or `503 postgres unavailable`).
- `GET /metrics` — Prometheus/OpenMetrics metrics (`dualguard_outbox_*`, `dualguard_relay_*`), plus OTLP trace export when `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
