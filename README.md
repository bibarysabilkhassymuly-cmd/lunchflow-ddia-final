# LunchFlow — High-Load Distributed Food Ordering Platform (DDIA Final Project)

LunchFlow is an event-driven, data-intensive microservices application built with **Python (FastAPI)**, **PostgreSQL (Primary + Streaming Read Replica)**, **Apache Kafka (KRaft)**, **Redis**, and **Protocol Buffers**.

See [docs/architecture.md](docs/architecture.md) for Mermaid diagrams and [docs/DEFENSE_GUIDE.md](docs/DEFENSE_GUIDE.md) for the live defense walkthrough.

## Project Structure

```text
lunchflow-final/
├── proto/lunchflow.proto              # Protobuf schemas (OrderCreated, PaymentEvent, KitchenEvent, DLQ)
├── infra/postgres/                    # Primary schema (HASH partitions, GIN, Partial index) + WAL Replica init
├── shared/
│   ├── kafka_producer.py              # Kafka Producer (acks=all, idempotent) + Outbox Relay (SKIP LOCKED)
│   ├── kafka_consumer.py              # Kafka Consumer + Idempotent dedup + Retries + DLQ
│   ├── db.py                          # PostgreSQL Primary/Replica pools, ACID tx, CQRS LSN check
│   ├── redis_locks.py                 # Redis rate limiter + Distributed Lease + Fencing Token
│   ├── proto_codec.py                 # Protobuf encoder/decoder + JSON comparison
│   └── patterns.py                    # LamportClock, ConsistentHashRing, CircuitBreaker, retry_with_backoff
├── services/
│   ├── order/
│   │   ├── main.py                    # FastAPI routes, ACID order + Outbox producer, Diagnostics, Load Test
│   │   ├── consumer.py                # Kafka Consumer (updates order status from Payment & Kitchen events)
│   │   └── static/index.html          # Interactive Control Panel UI
│   ├── payment/
│   │   ├── main.py                    # FastAPI (/health, /payments, /chaos) + Outbox/Consumer lifecycle
│   │   └── consumer.py                # Kafka Consumer (OrderCreated -> charge; KitchenRejected -> Saga refund)
│   ├── kitchen/
│   │   ├── main.py                    # FastAPI (/health, /tickets) + Outbox/Consumer lifecycle
│   │   └── consumer.py                # Kafka Consumer (PaymentSucceeded -> MealPrepared / KitchenRejected)
│   └── notification/
│       ├── main.py                    # FastAPI (/health, /notifications) + Consumer lifecycle
│       └── consumer.py                # Kafka Consumer (persists alerts with Lamport ordering)
├── scripts/                           # demo.py & loadtest.py
├── tests/                             # Unit tests (test_patterns.py)
└── docker-compose.yml                 # 4 services + PG Primary/Replica + Redis + Kafka KRaft + Kafka UI
```

## Quick Start

```bash
docker compose up --build -d
```

- **Control Panel UI**: http://localhost:18001
- **Swagger UI (API Docs)**: http://localhost:18001/docs
- **Kafka UI**: http://localhost:18080

Run demo / load test scripts:
```bash
python scripts/demo.py
python scripts/loadtest.py http://localhost:18001 60 12
```
