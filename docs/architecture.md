# LunchFlow Final — System Architecture

## 1. Component & Data-Flow Diagram

```mermaid
flowchart TB
    Client["Control Panel (:8001) / Swagger / Load Script"] -->|"HTTP / JSON"| OS["Order Service (:8001, FastAPI)"]

    subgraph RedisCluster["Redis (:16379)"]
        RL["Sliding-Window Rate Limit"]
        LL["Distributed Lease + Fencing Seq"]
    end

    OS -->|"Rate Limit"| RL
    OS -->|"CQRS Read (Optional LSN Check)"| PGR[("PostgreSQL Read Replica :15433")]
    OS -->|"ACID Tx (Idempotency + Stock Lock + Outbox)"| PGP[("PostgreSQL Primary :15432")]
    PGP -->|"WAL Streaming Replication"| PGR

    OS -->|"Outbox Relay (FOR UPDATE SKIP LOCKED, Protobuf)"| K["Apache Kafka KRaft (6 Partitions)"]

    K -->|"orders.events"| PS["Payment Service (:8002, FastAPI)"]
    PS -->|"Redis Lease + Fencing Token"| LL
    PS -->|"Circuit Breaker + Retries"| PGP
    PS -->|"Poison Message"| DLQ["orders.dlq + dead_letter_events"]

    K -->|"payments.events"| KS["Kitchen Service (:8003, FastAPI)"]
    KS -->|"MealPrepared / KitchenRejected"| K
    KS -->|"KitchenRejected Saga Refund"| PS

    K -->|"payments.events & kitchen.events"| NS["Notification Service (:8004, FastAPI)"]
    NS -->|"Idempotent Insert + Lamport"| PGP
```

## 2. Saga & Transactional Outbox Sequence

```mermaid
sequenceDiagram
    autonumber
    participant U as Client
    participant O as Order Service
    participant PG as PostgreSQL Primary
    participant K as Kafka (KRaft, 6p)
    participant P as Payment Service
    participant KT as Kitchen Service

    U->>O: POST /orders (Idempotency-Key)
    O->>PG: BEGIN REPEATABLE READ (Check Idempotency + Lock menu_inventory + Insert orders_p0..p3 + outbox_events Protobuf)
    O->>PG: COMMIT
    O-->>U: 201 Created (Primary LSN)

    O->>K: Outbox Relay publishes OrderCreated (Protobuf, acks=all, key=order_id)
    K->>P: Consume OrderCreated
    P->>P: Acquire Redis Lease + Fencing Token
    P->>PG: Insert payments (fencing_token) + PaymentSucceeded Outbox
    P->>K: Outbox Relay publishes PaymentSucceeded

    K->>KT: Consume PaymentSucceeded
    alt Meal Available
        KT->>PG: Update READY + MealPrepared Outbox
        KT->>K: Publish MealPrepared -> Order status READY
    else Meal == TEST_KITCHEN_FAIL (Saga Compensation)
        KT->>K: Publish KitchenRejected
        K->>P: Payment Service refunds (REFUNDED) + restores stock_qty
        P->>K: Publish PaymentRefunded -> Order status COMPENSATED
    end
```
