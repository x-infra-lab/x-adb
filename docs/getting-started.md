# Getting Started

This guide walks you through building, running, and querying X-ADB from scratch.

## Prerequisites

- **JDK 11+** (OpenJDK or Oracle JDK)
- **Maven 3.6+**
- **2GB+ free memory** (for running FE + BE instances)

Verify your environment:

```bash
java -version   # Should show 11+
mvn -version    # Should show 3.6+
```

---

## Build

```bash
git clone https://github.com/x-infra-lab/x-adb.git
cd x-adb

# Full build (skip tests for speed)
mvn clean install -DskipTests

# Build with tests
mvn clean install
```

Build produces:
- `x-adb-fe/target/x-adb-fe-1.0.0-SNAPSHOT.jar`
- `x-adb-be/target/x-adb-be-1.0.0-SNAPSHOT.jar`

---

## Start a Cluster

### 1. Start Frontend (FE)

```bash
java -jar x-adb-fe/target/x-adb-fe-1.0.0-SNAPSHOT.jar [mysqlPort] [grpcPort]
```

Default ports:
- MySQL protocol: `3307`
- gRPC (for BE communication): `50051`

Example:
```bash
java -jar x-adb-fe/target/x-adb-fe-1.0.0-SNAPSHOT.jar 3307 50051
```

### 2. Start Backend (BE)

```bash
java -jar x-adb-be/target/x-adb-be-1.0.0-SNAPSHOT.jar \
  --be-host localhost \
  --be-port 9091 \
  --fe-host localhost \
  --fe-port 50051
```

Start additional BE nodes on different ports:
```bash
java -jar x-adb-be/target/x-adb-be-1.0.0-SNAPSHOT.jar \
  --be-host localhost \
  --be-port 9092 \
  --fe-host localhost \
  --fe-port 50051

java -jar x-adb-be/target/x-adb-be-1.0.0-SNAPSHOT.jar \
  --be-host localhost \
  --be-port 9093 \
  --fe-host localhost \
  --fe-port 50051
```

BEs register with the FE automatically via gRPC heartbeat.

### 3. Connect via MySQL Client

```bash
mysql -h 127.0.0.1 -P 3307 -u root
```

Or via JDBC:
```
jdbc:mysql://localhost:3307/default
```

---

## Quick Tutorial

### Create a Database and Table

```sql
CREATE DATABASE demo;
USE demo;

CREATE TABLE events (
    event_id INT,
    user_id INT,
    event_type VARCHAR(50),
    amount DOUBLE,
    event_time TIMESTAMP
) DISTRIBUTED BY HASH(user_id) BUCKETS 4;
```

### Insert Data

```sql
INSERT INTO events VALUES (1, 100, 'purchase', 99.99, '2024-01-15 10:30:00');
INSERT INTO events VALUES (2, 101, 'purchase', 49.99, '2024-01-15 11:00:00');
INSERT INTO events VALUES (3, 100, 'refund', 25.00, '2024-01-15 14:00:00');
INSERT INTO events VALUES (4, 102, 'purchase', 199.99, '2024-01-16 09:00:00');
INSERT INTO events VALUES (5, 101, 'purchase', 75.00, '2024-01-16 15:30:00');
```

### Query Data

```sql
-- Simple scan
SELECT * FROM events WHERE amount > 50;

-- Aggregation
SELECT user_id, COUNT(*) as cnt, SUM(amount) as total
FROM events
GROUP BY user_id
ORDER BY total DESC;

-- Filter with expressions
SELECT event_type, AVG(amount)
FROM events
WHERE event_time >= '2024-01-16 00:00:00'
GROUP BY event_type;
```

### DDL Operations

```sql
-- Add column
ALTER TABLE events ADD COLUMN category VARCHAR(30);

-- Drop column
ALTER TABLE events DROP COLUMN category;

-- Truncate table
TRUNCATE TABLE events;

-- Drop table
DROP TABLE events;
DROP DATABASE demo;
```

---

## Partitioned Tables

### Hash Partition

```sql
CREATE TABLE orders (
    order_id INT,
    customer_id INT,
    total DOUBLE,
    order_date DATE
) DISTRIBUTED BY HASH(order_id) BUCKETS 8;
```

### Range Partition

```sql
CREATE TABLE logs (
    log_id BIGINT,
    level VARCHAR(10),
    message VARCHAR(500),
    log_date DATE
) PARTITION BY RANGE(log_date) (
    PARTITION p202401 VALUES LESS THAN ('2024-02-01'),
    PARTITION p202402 VALUES LESS THAN ('2024-03-01'),
    PARTITION p202403 VALUES LESS THAN ('2024-04-01')
) DISTRIBUTED BY HASH(log_id) BUCKETS 4;
```

### Unique Key Table (Merge-on-Read)

```sql
CREATE TABLE users (
    user_id INT,
    name VARCHAR(100),
    email VARCHAR(200),
    updated_at TIMESTAMP
) UNIQUE KEY(user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 4;

-- Upsert: later inserts with same key overwrite
INSERT INTO users VALUES (1, 'Alice', 'alice@example.com', NOW());
INSERT INTO users VALUES (1, 'Alice Chen', 'alice.chen@example.com', NOW());
-- Only the latest row for user_id=1 is visible
```

---

## Stream Load (Bulk Ingestion)

For high-throughput data loading:

```sql
STREAM LOAD INTO events (event_id, user_id, event_type, amount, event_time)
VALUES
(100, 200, 'click', 0, '2024-02-01 08:00:00'),
(101, 201, 'purchase', 150.00, '2024-02-01 08:15:00'),
(102, 202, 'view', 0, '2024-02-01 08:30:00');
```

---

## JOIN Queries

```sql
CREATE TABLE customers (
    customer_id INT,
    name VARCHAR(100),
    city VARCHAR(50)
) DISTRIBUTED BY HASH(customer_id) BUCKETS 4;

INSERT INTO customers VALUES (100, 'Alice', 'Beijing');
INSERT INTO customers VALUES (101, 'Bob', 'Shanghai');

-- Hash join
SELECT c.name, e.event_type, e.amount
FROM events e
JOIN customers c ON e.user_id = c.customer_id
WHERE e.amount > 50;
```

### Colocate Join (Local Join)

When two tables share the same distribution key and bucket count, joins are local (no network shuffle):

```sql
CREATE TABLE orders (
    user_id INT,
    order_id INT,
    amount DOUBLE
) DISTRIBUTED BY HASH(user_id) BUCKETS 4
PROPERTIES ("colocate_with" = "user_group");

CREATE TABLE profiles (
    user_id INT,
    name VARCHAR(100)
) DISTRIBUTED BY HASH(user_id) BUCKETS 4
PROPERTIES ("colocate_with" = "user_group");

-- This join is executed locally (no shuffle)
SELECT p.name, SUM(o.amount)
FROM orders o JOIN profiles p ON o.user_id = p.user_id
GROUP BY p.name;
```

---

## Running Tests

```bash
# Unit tests (FE)
mvn test -pl x-adb-fe

# Unit tests (BE)
mvn test -pl x-adb-be

# Integration tests (starts FE + 2 BEs, runs 95 end-to-end tests)
mvn test -pl x-adb-integration-tests

# Specific test
mvn test -pl x-adb-integration-tests -Dtest="EndToEndTest#testSimpleSelect"
```

---

## Configuration

### FE Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| MySQL port | 3307 | Client connection port |
| gRPC port | 50051 | BE communication port |
| Max connections | 1024 | MySQL max concurrent connections |
| Query timeout | 30s | Maximum query execution time |
| Slow query threshold | 1000ms | Log queries slower than this |

### BE Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| gRPC port | 9091 | FE communication port |
| Pipeline workers | CPU cores | Parallel execution threads |
| Heartbeat interval | 5s | Registration heartbeat |
| Compaction threads | 2 | Background compaction |
| Memory limit | 80% heap | Pipeline execution memory |

---

## Troubleshooting

### Connection refused on port 3307
- Ensure FE is started and healthy
- Check if another process occupies the port: `lsof -i :3307`

### BE not registered
- Verify FE gRPC port (50051) is reachable from BE host
- Check BE logs for registration errors
- Ensure BE `--fe-host` and `--fe-port` are correct

### Query timeout
- Check BE logs for pipeline execution errors
- Ensure sufficient pipeline worker threads (default = CPU cores)
- For large queries, consider adding more BE nodes

### Out of memory
- Increase JVM heap: `-Xmx4g`
- Reduce concurrent query count
- Enable spill-to-disk for large aggregations
