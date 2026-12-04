# Phase 4: Reference Applications (Naive vs. Resilient)

## 1. Problem Statement
Validating consistency guarantees and failure modes requires realistic business workflows. Unit tests with in-memory mocks fail to capture socket timeouts, network disconnects, connection pool limits, or OS process terminations. To conclusively demonstrate the dual-write flaw and DualGuard's resolution, we require two concrete application models operating on the identical business domain: Order Creation $\rightarrow$ Shipping Label Fulfillment.

---

## 2. Technical Solution
We construct two reference applications sharing identical domain boundaries:
1. **The Naive Service (`demo/naive`):**
   - Implements sequential execution: `tx.Commit()` $\rightarrow$ `kafka.WriteMessages()`.
   - Contains an intentional chaos hook (toggleable via environment variable) to simulate crashes, thread starvation, or network timeouts immediately after database commit.
2. **The Resilient Architecture (`demo/order-service` & `demo/shipping-service`):**
   - **Order Service:** Exposes `POST /orders`. Uses `pkg/outbox` to atomically write the order record and outbox event in PostgreSQL, running an embedded `internal/relay` worker to stream events to Kafka.
   - **Shipping Service:** Long-running consumer using `pkg/consumer` listening to topic `orders.placed`. Processes incoming events idempotently and writes shipment records to its local database.

---

## 3. Deliverables
- `demo/naive/main.go`: Broken sequential dual-write HTTP service with chaos injection hooks.
- `demo/order-service/main.go`: Resilient producer HTTP service with outbox integration.
- `demo/order-service/handler.go`: HTTP handler logic for order placement.
- `demo/order-service/model.go`: Domain model (`Order`, `OrderPlacedEvent`).
- `demo/shipping-service/main.go`: Consumer daemon with idempotent processing.
- `demo/shipping-service/handler.go`: Domain handler generating shipment records.
- `demo/shipping-service/model.go`: Domain model (`Shipment`).
- `deployments/docker-compose.yml`: Multi-service compose file wiring PostgreSQL, Kafka, and both demo stacks.

---

## 4. Manual Verification & Testing Expectations
To verify Phase 4 manually:
1. Boot all services via Docker Compose:
   ```bash
   docker compose up -d postgres kafka order-service shipping-service naive-service
   ```
2. **Happy Path Verification (Resilient Stack):**
   - Send order request:
     ```bash
     curl -X POST http://localhost:8081/orders -H "Content-Type: application/json" \
          -d '{"customer_id": "cust-01", "total_amount": 149.50, "items": ["item-A", "item-B"]}'
     ```
   - Query Order DB: `SELECT * FROM orders WHERE customer_id = 'cust-01';` (Order exists).
   - Query Shipping DB: `SELECT * FROM shipments WHERE order_id = '<order_id>';` (Shipment generated).
   - Check Outbox Table: `SELECT status FROM outbox_events;` (Status is `PUBLISHED`).
3. **Happy Path Verification (Naive Stack):**
   - Send order to naive port (`8082`): Order and shipment are both created under normal network conditions.

---

## 5. High-Level Design (HLD)

```mermaid
flowchart TD
    subgraph NaiveArchitecture["Broken Naive Dual-Write Architecture"]
        C1["Client Request"] -->|"POST /orders"| N1["Naive Order Service"]
        N1 -->|"Step 1: Write State"| DB1[("Postgres Orders DB")]
        N1 -.->|"Step 2: Unsafe Network Call<br/>(Crash Point)"| K1["Apache Kafka"]
        K1 --> S1["Shipping Service"]
    end

    subgraph ResilientArchitecture["DualGuard Resilient Architecture"]
        C2["Client Request"] -->|"POST /orders"| O2["Order Service"]
        O2 -->|"Step 1: Atomic Transaction"| DB2[("Postgres (Orders + Outbox)")]
        R2["DualGuard Relay Engine"] -->|"Step 2: Async Polling (SKIP LOCKED)"| DB2
        R2 -->|"Step 3: At-Least-Once Dispatch"| K2["Apache Kafka"]
        K2 -->|"Step 4: Consume Message"| S2["DualGuard Idempotent Consumer"]
        S2 -->|"Step 5: Deduplicate & Save"| DB3[("Postgres (Shipments + Dedup Keys)")]
    end
```

---

## 6. Low-Level Design (LLD) & Future Scalability

### 6.1 Order Domain Models
```go
package model

import "time"

type Order struct {
    ID         string    `json:"id"`
    CustomerID string    `json:"customer_id"`
    Amount     float64   `json:"amount"`
    Status     string    `json:"status"`
    CreatedAt  time.Time `json:"created_at"`
}

type OrderPlacedEvent struct {
    OrderID    string    `json:"order_id"`
    CustomerID string    `json:"customer_id"`
    Amount     float64   `json:"amount"`
    Timestamp  time.Time `json:"timestamp"`
}
```

### 6.2 HTTP Handler (Resilient Implementation)
```go
func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
    var req CreateOrderRequest
    json.NewDecoder(r.Body).Decode(&req)
    
    order := model.NewOrder(req.CustomerID, req.Amount)

    err := h.writer.WithTransaction(r.Context(), func(tx pgx.Tx) error {
        // 1. Write domain order
        if err := h.repo.InsertOrder(r.Context(), tx, order); err != nil {
            return err
        }
        // 2. Stage outbox event in same tx
        return h.writer.Enqueue(r.Context(), tx, event.NewEnvelope(
            "Order", order.ID, "OrderPlaced", order.ToEvent(),
        ))
    })

    if err != nil {
        http.Error(w, "Failed to place order", http.StatusInternalServerError)
        return
    }

    w.WriteHeader(http.StatusCreated)
    json.NewEncoder(w).Encode(order)
}
```

### 6.3 Scalability & Evolution Hooks
- **Decoupled Relay Microservice:** In high-traffic deployments, embedding the relay inside the API process couples HTTP compute resources to Kafka polling threads. The architecture allows extracting `internal/relay` into an independent daemon deployment scaling horizontally based on outbox table queue depth.
- **Consumer Group Parallelism:** Shipping service instances can scale from 1 to $N$ replicas across identical Kafka consumer groups, with partition-level hashing on `aggregate_id` ensuring sequential order processing per customer.
