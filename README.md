# CQRS and Event-Driven Analytics with Kafka Streams

A production-ready e-commerce analytics system implementing the **Command Query Responsibility Segregation (CQRS)** pattern using Apache Kafka and Kafka Streams.

## Architecture

The system is split into two independently deployable Spring Boot services:

```
┌─────────────────────────────────────────────────────────────────┐
│  Client                                                         │
│    │ POST /api/products                 GET /api/analytics/**   │
│    │ POST /api/orders                                           │
│    │ PUT  /api/orders/{id}/status                               │
└────┼────────────────────────────────────────┬────────────────────┘
     ▼                                        ▼
┌──────────────────────┐         ┌──────────────────────────────────┐
│  command-service :8080│         │   query-service :8081            │
│  Spring Boot + JPA   │         │   Spring Boot + Kafka Streams    │
│  ─────────────────── │         │   ────────────────────────────── │
│  Writes → PostgreSQL  │         │   Consumes events from Kafka     │
│  Publishes events     │──────▶ │   Builds materialized views      │
│  to Kafka             │  Kafka │   Exposes analytics via          │
└──────────────────────┘         │   Interactive Queries            │
     │                           └──────────────────────────────────┘
     ▼
┌──────────────────────┐
│  PostgreSQL           │
│  products + orders    │
└──────────────────────┘
```

### Kafka Topics

| Topic | Events | Key |
|---|---|---|
| `product-events` | `ProductCreated` | Product ID |
| `order-events` | `OrderCreated`, `OrderUpdated` | Order ID |
| `enriched-order-items` | Intermediate — order items joined with product data | Product ID |

### Queryable State Stores

| Store name | Contents | Key |
|---|---|---|
| `product-sales-store` | Total sales per product | Product ID (String) |
| `category-revenue-store` | Total revenue per category | Category name (String) |
| `hourly-sales-store` | 1-hour tumbling window totals (10-min grace period) | `"ALL"` + window start |

## Prerequisites

- Docker 20.10+ and Docker Compose v2
- Java 17 + Maven 3.9 (for running tests locally without Docker)

## Setup & Run

### 1. Configure environment

```bash
cp .env.example .env
# Edit .env and set SPRING_DATASOURCE_USERNAME and SPRING_DATASOURCE_PASSWORD
```

> **Required**: `SPRING_DATASOURCE_USERNAME` and `SPRING_DATASOURCE_PASSWORD` must be set.
> The application will refuse to start if these are absent — this prevents accidental use of weak defaults.

### 2. Start all services

```bash
docker-compose up --build -d
```

### 3. Verify health

```bash
docker-compose ps
# All 5 services should show status: Up (healthy)
```

Command service runs on port **8080**. Query service runs on port **8081**.

## Command API (port 8080)

### Create a product

```bash
curl -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"name":"Keyboard","category":"Accessories","price":49.99}'
# → 201 Created with {id, name, category, price}
# → Publishes ProductCreated event to product-events topic
```

### Create an order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":1,"items":[{"productId":1,"quantity":2,"price":49.99}]}'
# → 201 Created with {id, customerId, status: "CREATED", items}
# → Publishes OrderCreated event to order-events topic
```

### Update order status

```bash
curl -X PUT http://localhost:8080/api/orders/1/status \
  -H 'Content-Type: application/json' \
  -d '{"status":"PAID"}'
# → 200 OK with updated order
# → Publishes OrderUpdated event to order-events topic
# Valid statuses: CREATED, PAID, SHIPPED, CANCELLED, RETURNED
```

## Query API (port 8081)

### Product sales analytics

```bash
curl http://localhost:8081/api/analytics/products/1/sales
# → {"productId": 1, "totalSales": 99.98}
```

### Category revenue analytics

```bash
curl http://localhost:8081/api/analytics/categories/Accessories/revenue
# → {"category": "Accessories", "totalRevenue": 99.98}
```

### Hourly sales breakdown

```bash
curl 'http://localhost:8081/api/analytics/hourly-sales?start=2026-05-29T00:00:00Z&end=2026-05-30T00:00:00Z'
# → [{"windowStart":"...", "windowEnd":"...", "totalSales": 99.98}]
```

### Kafka Streams topology description

```bash
curl http://localhost:8081/api/analytics/topology
# → Plain text description of the Kafka Streams topology
```

## Tests

Run all unit tests from the repository root:

```bash
./mvnw test
```

Run tests and enforce Jacoco ≥ 70% line coverage (will fail build if below threshold):

```bash
./mvnw verify
```

Coverage reports (HTML) are generated at:

- `command-service/target/site/jacoco/index.html`
- `query-service/target/site/jacoco/index.html`

See [tests/README.md](tests/README.md) for a full test inventory.

## Project Structure

```
/
├── command-service/         # Write-side: REST API + PostgreSQL + Kafka producer
│   ├── src/
│   └── Dockerfile
├── query-service/           # Read-side: Kafka Streams topology + Interactive Queries API
│   ├── src/
│   └── Dockerfile
├── seeds/
│   └── init.sql             # Schema DDL + initial product data (auto-applied on first boot)
├── tests/
│   └── README.md            # Test inventory and instructions
├── docker-compose.yml       # Orchestrates: zookeeper, kafka, db, command-service, query-service
├── .env.example             # Documents all required environment variables
└── README.md
```

## Design Decisions

| Decision | Rationale |
|---|---|
| CQRS pattern | Decouples write performance from read/analytics workload |
| Exactly-once semantics (`exactly_once_v2`) | Guarantees aggregations are never double-counted across failures |
| `leftJoin` (order items ↔ products KTable) | Order items with unknown product IDs are categorized as `"UNKNOWN"` instead of dropped |
| 10-minute grace period on hourly windows | Tolerates slightly late-arriving events without data loss |
| Non-root Docker user | Reduces container attack surface |
| `@Valid` on all request bodies | Rejects invalid payloads at the API boundary before they reach the database |
| No credential fallbacks in `application.yml` | Forces fail-fast behaviour; prevents accidental use of weak defaults |

## Security Notes

- Database credentials must be supplied via `SPRING_DATASOURCE_USERNAME` and `SPRING_DATASOURCE_PASSWORD` environment variables. The application will not start without them.
- Error responses never include stack traces or internal exception messages.
- Kafka poison-pill events are logged at `WARN` level (with only the exception class name) and filtered — the topology never crashes.
