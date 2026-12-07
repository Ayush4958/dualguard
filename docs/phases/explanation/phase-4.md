# Phase 4 Explanation: Reference Applications (Naive vs. Resilient)

## 1. What Was Built
1. **Multi-Database Initialization (`deployments/postgres/init.sql`):** Provisions an isolated `dualguard_naive` PostgreSQL database alongside the default `dualguard` database so Phase 4 and Phase 5 consistency checks compare both systems without cross-contamination.
2. **Shared Demo Kit (`demo/internal/demokit/`):**
   - `domain.go`: Canonical `Order`, `OrderPlacedEvent`, and `Shipment` domain models, plus `ParseCreateOrderRequest` supporting both `amount` and `total_amount` JSON payload conventions.
   - `schema.go`: PostgreSQL connection pool initialization (`ConnectPool`, auto-creating missing target databases on SQLSTATE `3D000`) and idempotent `CREATE TABLE IF NOT EXISTS` bootstrappers for `orders`, `outbox_events`, `shipments`, and `idempotency_keys`.
   - `http.go`: Shared JSON/error responders, `/healthz` handler (`pool.Ping`), and environment/CSV helpers.
   - `kafka.go`: `EnsureKafkaTopic` helper dialing broker controllers to create topics and verify elected partition leaders before naive consumer startup.
3. **Resilient Order & Shipping Pipeline (`demo/order-service/` & `demo/shipping-service/`):**
   - `order-service` (`:8081`): Accepts `POST /orders` and `GET /orders/{id}`, persisting the order and staging an `OrderPlaced` `pkg/event.Envelope` inside the same ACID transaction (`pkg/outbox.Writer`), while running an embedded `internal/relay.Relay` publishing to `orders.placed`.
   - `shipping-service` (`:8083`): Subscribes to `orders.placed` (`shipping-service` group) via `pkg/consumer.Consumer`, atomically writing `shipments` inside the deduplicated `idempotency_keys` transaction and exposing `GET /shipments` and `GET /healthz`.
4. **Consumer Cold-Start Hardening (`pkg/consumer/idempotent.go`):** Updated `pkg/consumer` to wait for elected topic partitions before instantiating `kafka.NewReader` inside `Start(ctx)` and enable `WatchPartitionChanges: true` (`PartitionWatchInterval: 2s`).
5. **Naive Dual-Write Baseline (`demo/naive/main.go`):** Serves `POST /orders`, `GET /orders/{id}`, `GET /shipments`, and `GET /healthz` on `:8082` against `dualguard_naive` and `orders.naive.placed`. Intentionally commits to PostgreSQL *before* attempting an unguarded `kafka.Writer.WriteMessages` publish, with `CHAOS_DELAY_MS`, `CHAOS_CRASH_EVERY_N`, and golden-ratio deterministic `CHAOS_DROP_RATE` hooks injected right between the two operations.
6. **Containerized 5-Service Stack (`deployments/Dockerfile`, `deployments/docker-compose.yml`, `Makefile`):** Parameterized zero-CGo Alpine builder (`ARG TARGET_PKG`) orchestrating `postgres`, `kafka` (3.8.1 KRaft), `order-service`, `shipping-service`, and `naive-service`, wired with `make demo-up`, `make demo-down`, and `make demo-logs`.
7. **Unit & End-to-End Verification:** Unit tests across `demokit`, `order-service`, `shipping-service`, and `naive`, plus live 5-container Compose verification proving resilient zero-loss delivery alongside reproducible naive dual-write loss under `CHAOS_DROP_RATE=1.0` and `CHAOS_CRASH_EVERY_N=1`.

---

## 2. Why It Is Needed
A standalone transactional outbox library cannot prove architectural correctness unless contrasted directly against the broken dual-write pattern it replaces:
- **Resilient Pipeline:** Order creation and event staging succeed or fail atomically inside one database transaction; relay retries and consumer deduplication decouple broker availability from HTTP request commits.
- **Naive Baseline:** Separating DB commit (`tx.Commit()`) from Kafka publishing (`writer.WriteMessages(...)`) leaves an unguarded failure window—if the process crashes or drops the publish after committing to Postgres, the order persists permanently while downstream `shipments` never execute, creating silent cross-system divergence (`orders > shipments`).

---

## 3. How It Works Technically Under the Hood

### 3.1 Isolated Side-by-Side Data Planes
| Component | Resilient Stack (`order-service` + `shipping-service`) | Naive Baseline (`naive-service`) |
|---|---|---|
| **HTTP Ports** | `:8081` (Orders) / `:8083` (Shipments) | `:8082` (Orders + Shipments) |
| **PostgreSQL DB** | `dualguard` | `dualguard_naive` |
| **Kafka Topic** | `orders.placed` | `orders.naive.placed` |
| **Consumer Group** | `shipping-service` (`pkg/consumer`) | `naive-shipping-service` (raw `kafka.Reader`, non-idempotent) |
| **Consistency Guarantee** | ACID DB + Outbox TX + Relay + Idempotent Consumer | Sequential DB commit $\rightarrow$ unguarded Kafka write |

### 3.2 Solving the `kafka-go` Empty-Generation Startup Race
During Compose cold-start verification where `shipping-service` started before `orders.placed` had elected partitions on Kafka, `segmentio/kafka-go`'s `ConsumerGroup` hit an initialization race:
1. `assignTopicPartitions` auto-created `orders.placed` (`UnknownTopicOrPartition`) and assigned `0` partitions to Generation 1.
2. Milliseconds later, Kafka finished loading all 3 partitions—so even with `WatchPartitionChanges: true`, `partitionWatcher`'s baseline sample (`oParts`) read `3` and never saw a count change (`3 == 3`), leaving Generation 1 stuck on zero partitions.
3. Moving `kafka.NewReader` construction from `consumer.New(...)` into `Start(ctx)` right after `waitForTopicPartitions` verifies at least one partition with an elected `Leader.ID >= 0` guarantees Generation 1 always joins with full partition assignments.

### 3.3 Deterministic Naive Fault Injection
Between `tx.Commit(r.Context())` and `h.writer.WriteMessages(...)`, `demo/naive/main.go` evaluates three environment-configurable chaos hooks in order:
1. `CHAOS_DELAY_MS`: Widens the partial-commit window (`orders` visible before any Kafka event exists).
2. `CHAOS_CRASH_EVERY_N`: Simulates an abrupt container death right after DB commit (`os.Exit(1)`).
3. `CHAOS_DROP_RATE`: Uses a deterministic golden-ratio quasi-random sequence (`math.Mod(float64(seq)*0.6180339887498949, 1.0) < rate`) to drop Kafka writes after DB commit and return HTTP `500`, leaving orphaned rows in `dualguard_naive.orders`.
