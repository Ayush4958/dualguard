# DualGuard: Technical Architecture & Stack Selection

## 1. Stack Matrix

| Layer | Selected Technology | Primary Alternatives Considered |
|---|---|---|
| **Core Language** | **Go (1.22+)** | Rust, Java, Python |
| **Primary Datastore** | **PostgreSQL 16** | MySQL 8, MongoDB, DynamoDB |
| **PostgreSQL Driver** | **`jackc/pgx/v5`** | `database/sql` + `lib/pq`, `gorm` |
| **Message Broker** | **Apache Kafka 3.x** | RabbitMQ, Redis Streams, AWS SQS |
| **Kafka Client** | **`segmentio/kafka-go`** | `confluent-kafka-go`, `IBM/sarama` |
| **Fault Injection** | **Shopify Toxiproxy** | Chaos Mesh, manual OS kill scripts |
| **Telemetry & Metrics** | **OpenTelemetry + Prometheus** | Jaeger standalone, Datadog SDK |
| **Environment Orchestration** | **Docker Compose + Testcontainers-Go** | Local native installs, Minikube |

---

## 2. In-Depth Component Analysis & Trade-Offs

### 2.1 Language: Go (1.22+)
* **Why Go:**
  - **Concurrency Primitives:** Relays and consumers require long-running loops, background goroutines, and cancellation handling via `context.Context`. Go's runtime scheduler handles thousands of lightweight concurrent routines with low overhead.
  - **Cloud-Native Dominance:** The primary target positions (Distributed Systems, Infrastructure, Core Backend) rely heavily on Go (Docker, Kubernetes, CockroachDB, HashiCorp stack).
  - **Low Cognitive Overhead for Reviewers:** Go's explicit error handling and readable syntax make concurrent transaction logic easy to inspect during technical interviews.
* **Why Not Alternatives:**
  - *Rust:* High development overhead fighting lifetime borrow semantics on I/O-heavy polling loops. Yields no practical performance benefit for a network/database-bound library.
  - *Java:* Over-saturated ecosystem (`Debezium`, `Eventuate`). Building in Java solves an already solved problem in that ecosystem and fails to fill an open-source gap.
  - *Python:* Global Interpreter Lock (GIL) and poor high-throughput I/O parallelism make it fragile for high-volume background polling relays.

---

### 2.2 Primary Datastore: PostgreSQL 16
* **Why PostgreSQL:**
  - **Row-Level Concurrency (`FOR UPDATE SKIP LOCKED`):** Allows multiple relay workers to concurrently poll the `outbox_events` table without locking out each other or blocking on already-claimed rows.
  - **Strict Multi-Statement ACID Transactions:** Guarantees absolute atomicity between the primary business record write and the outbox event entry.
  - **WAL Architecture:** Provides an architectural upgrade path to Change Data Capture (CDC) via logical replication decoding.
* **Why Not Alternatives:**
  - *MySQL 8:* While MySQL 8 added `SKIP LOCKED`, transaction isolation behaviors, lock escalation quirks, and secondary index lock dynamics add unnecessary edge-case complexity.
  - *MongoDB / NoSQL:* Distributed multi-document ACID transactions introduce high latency and are not typical for core transactional banking/order backbones.

---

### 2.3 PostgreSQL Driver: `jackc/pgx/v5`
* **Why `pgx`:**
  - Direct PostgreSQL frontend/backend wire protocol implementation.
  - Native support for connection pools (`pgxpool`) optimized for concurrent transaction boundaries.
  - Eliminates the reflection overhead of the standard `database/sql` interface.
* **Why Not Alternatives:**
  - *GORM / ORMs:* ORMs obscure transaction lifecycle boundaries, query locking hints (`FOR UPDATE SKIP LOCKED`), and connection checkout behavior. Critical distributed safety logic should be explicit.
  - *`lib/pq`:* Deprecated, unmaintained, and missing modern v5 protocol and pooling optimizations.

---

### 2.4 Message Broker: Apache Kafka 3.x
* **Why Kafka:**
  - **Immutable Distributed Commit Log:** Retains messages on disk by retention policy, enabling deterministic message replays for failure recovery and consumer offset rewinds.
  - **Partitioning & Ordering Guarantees:** Ensures strict chronological ordering on partition keys (e.g., `aggregate_id`), essential for domain event state transitions.
  - **At-Least-Once Semantics:** Exactly mirrors real-world distributed network semantics where duplicates occur, directly proving the need for our Idempotent Consumer layer.
* **Why Not Alternatives:**
  - *RabbitMQ:* Traditional broker; queues remove messages once acknowledged. Testing replay and offset management is less natural than on an append-only log.
  - *Redis Streams:* Primarily in-memory. Persistence durability guarantees under sudden OS/container crashes do not match Kafka's disk-first write-ahead log.

---

### 2.5 Kafka Go Driver: `segmentio/kafka-go`
* **Why `kafka-go`:**
  - **Pure Go (Zero CGo):** Compiles natively across Linux, macOS, and Windows with standard Go toolchains. Enables zero-friction local development, CI builds, and containerization.
  - Clean, idiomatic API supporting standard Go `context.Context` for read/write deadlines.
* **Why Not Alternatives:**
  - *`confluent-kafka-go`:* Wraps the C library `librdkafka`. Requires CGo, system-level dynamic linker dependencies, and complicates cross-compilation across diverse environments.
  - *`IBM/sarama`:* Historical standard, but features a dated, sprawling API with higher complexity around low-level consumer group rebalancing.

---

### 2.6 Fault Injection: Shopify Toxiproxy
* **Why Toxiproxy:**
  - Programmatic, dynamic TCP fault injection.
  - Exposes an HTTP API and Go client SDK to simulate real-world failure modes: latency injection, bandwidth limits, TCP packet drops, and sudden connection closures.
  - Operates at the transport layer, independent of application logic.
* **Why Not Alternatives:**
  - *Chaos Mesh / Litmus:* Requires an active Kubernetes cluster, introducing excessive local developer overhead.
  - *Ad-hoc OS scripts (iptables / process kill):* Non-deterministic, platform-dependent (fails on macOS/Windows), and difficult to clean up reliably inside automated CI runs.

---

## 3. How This Stack Supports a Resilient Production Architecture

1. **Transactional Atomicity (Go + pgx + Postgres):**
   Explicit transaction boundaries ensure zero possibility of partial writes where a business mutation succeeds while an outbox record is omitted.
2. **Scalable Asynchronous Polling (Postgres `SKIP LOCKED` + Go routines):**
   Multiple relay instances can scale horizontally across application pods, claiming distinct outbox row batches concurrently with zero locking contention.
3. **Partitioned Ordering & Replay (Kafka):**
   Maintains strict ordering per aggregate key, allowing consumers to reconstruct state changes sequentially even under network re-transmissions.
4. **Reproducible Failure Verification (Toxiproxy + Testcontainers):**
   Tests spin up actual instances of PostgreSQL and Kafka within Docker, inject TCP drops between them mid-transaction, and verify data integrity deterministically.
