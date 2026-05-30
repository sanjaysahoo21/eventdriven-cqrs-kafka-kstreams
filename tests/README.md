# Tests

Automated tests follow the standard Maven source-layout convention:

| Service | Test location |
|---|---|
| command-service | `../command-service/src/test/java/com/example/command/` |
| query-service | `../query-service/src/test/java/com/example/query/` |

## Running Tests

Run all tests from the repository root and generate Jacoco coverage reports:

```bash
./mvnw test
```

Build and verify (includes Jacoco coverage check — requires ≥ 70% line coverage):

```bash
./mvnw verify
```

## Coverage Reports

After running tests, HTML reports are generated at:

- `../command-service/target/site/jacoco/index.html`
- `../query-service/target/site/jacoco/index.html`

## Test Inventory

### command-service

| Class | Description |
|---|---|
| `CommandControllerTest` | Unit tests for REST endpoints using MockMvc (no Spring context needed) |
| `CommandServiceTest` | Unit tests for business logic — verifies DB writes and Kafka event publishing using Mockito |

### query-service

| Class | Description |
|---|---|
| `TopologyBuilderTest` | Tests the Kafka Streams topology using `TopologyTestDriver`. Verifies product sales aggregation, category revenue aggregation, hourly windowed aggregation, and that non-CREATED order events are filtered. |
