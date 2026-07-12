# API Reference

X-ADB exposes two levels of API:

1. **SQL Interface** — MySQL-compatible SQL via port 3307
2. **gRPC Internal API** — Communication between FE and BE nodes

---

## SQL Interface

### Supported SQL Statements

#### DDL (Data Definition Language)

| Statement | Syntax |
|-----------|--------|
| CREATE DATABASE | `CREATE DATABASE [IF NOT EXISTS] db_name` |
| DROP DATABASE | `DROP DATABASE [IF EXISTS] db_name` |
| USE DATABASE | `USE db_name` |
| SHOW DATABASES | `SHOW DATABASES` |
| CREATE TABLE | See below |
| DROP TABLE | `DROP TABLE [IF EXISTS] [db_name.]table_name` |
| TRUNCATE TABLE | `TRUNCATE TABLE [db_name.]table_name` |
| ALTER TABLE ADD COLUMN | `ALTER TABLE tbl ADD COLUMN col_name type` |
| ALTER TABLE DROP COLUMN | `ALTER TABLE tbl DROP COLUMN col_name` |
| SHOW TABLES | `SHOW TABLES` |
| DESCRIBE | `DESC table_name` / `DESCRIBE table_name` |

**CREATE TABLE full syntax:**

```sql
CREATE TABLE [IF NOT EXISTS] [db_name.]table_name (
    column_name data_type [NOT NULL] [DEFAULT value],
    ...
) [UNIQUE KEY(col1, col2, ...)]
[PARTITION BY RANGE(col) (
    PARTITION name VALUES LESS THAN (value),
    ...
)]
DISTRIBUTED BY HASH(col) BUCKETS n
[PROPERTIES (
    "replication_num" = "3",
    "colocate_with" = "group_name",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-3",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p"
)];
```

#### DML (Data Manipulation Language)

| Statement | Syntax |
|-----------|--------|
| INSERT | `INSERT INTO tbl [(cols)] VALUES (vals), ...` |
| UPDATE | `UPDATE tbl SET col=val, ... WHERE predicate` |
| DELETE | `DELETE FROM tbl WHERE predicate` |
| STREAM LOAD | `STREAM LOAD INTO tbl (cols) VALUES (vals), ...` |

#### DQL (Data Query Language)

```sql
SELECT [DISTINCT] expr [AS alias], ...
FROM table_name [alias]
[JOIN table_name [alias] ON condition]
[WHERE predicate]
[GROUP BY expr, ...]
[HAVING predicate]
[ORDER BY expr [ASC|DESC], ...]
[LIMIT n]
[UNION ALL SELECT ...]
```

**Supported expressions:**
- Arithmetic: `+`, `-`, `*`, `/`
- Comparison: `=`, `!=`/`<>`, `<`, `<=`, `>`, `>=`
- Logical: `AND`, `OR`, `NOT`
- Predicates: `IS NULL`, `IS NOT NULL`, `BETWEEN...AND`, `IN (...)`, `NOT IN (...)`, `LIKE`
- Functions: `COUNT(*)`, `COUNT(col)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)`
- Expressions: `CASE WHEN...THEN...ELSE...END`, `CAST(expr AS type)`

#### Utility Statements

| Statement | Syntax |
|-----------|--------|
| ANALYZE TABLE | `ANALYZE TABLE table_name` |
| SHOW BACKENDS | `SHOW BACKENDS` |

---

## Data Types

| SQL Type | Size | Range | Notes |
|----------|------|-------|-------|
| BOOLEAN | 1B | true/false | |
| INT | 4B | -2^31 to 2^31-1 | |
| BIGINT | 8B | -2^63 to 2^63-1 | |
| FLOAT | 4B | IEEE 754 single | |
| DOUBLE | 8B | IEEE 754 double | |
| VARCHAR(n) | var | Up to n characters | n is max length |
| DATE | 4B | '0001-01-01' to '9999-12-31' | |
| TIMESTAMP | 8B | Date + time with ms | |
| DECIMAL | 16B | Exact numeric | |

---

## gRPC Services (Internal)

All proto definitions are in `x-adb-protocol/src/main/proto/xadb/`.

### BackendService

Used for BE registration and heartbeat.

```protobuf
service BackendService {
    rpc Register (PRegisterRequest) returns (PRegisterResponse);
    rpc Heartbeat (PHeartbeatRequest) returns (PHeartbeatResponse);
}
```

| RPC | Direction | Purpose |
|-----|-----------|---------|
| Register | BE → FE | Register new BE with the cluster |
| Heartbeat | BE → FE | Periodic liveness check + capacity report |

### QueryService

Used for distributed query execution.

```protobuf
service QueryService {
    rpc ExecuteFragment (PFragmentRequest) returns (PFragmentResponse);
    rpc CancelFragment (PCancelFragmentRequest) returns (PCancelFragmentResponse);
}
```

| RPC | Direction | Purpose |
|-----|-----------|---------|
| ExecuteFragment | FE → BE | Execute a query fragment on a BE |
| CancelFragment | FE → BE | Cancel a running query |

**PFragmentRequest fields:**

| Field | Type | Description |
|-------|------|-------------|
| query_id | string | Unique query identifier |
| tablet_id | int64 | Target tablet to scan |
| version | int64 | Data version for MVCC |
| required_columns | string[] | Columns to read |
| predicate | PExpr | Pushdown filter |
| limit | int64 | Row limit |
| aggregate | PAggregateInfo | Aggregation spec |
| broadcast_join | PBroadcastJoinInfo | Join build-side data |
| fragment_id | int32 | Fragment identifier |
| exchange_targets | PExchangeTarget[] | Downstream exchange destinations |
| scan_ranges | PTabletScanRange[] | Multiple tablets to scan |
| output_schema | PTableSchema | Output column schema |

### ExchangeService

Used for data shuffle between BE nodes during distributed queries.

```protobuf
service ExchangeService {
    rpc TransmitData (PTransmitDataRequest) returns (PTransmitDataResponse);
}
```

| RPC | Direction | Purpose |
|-----|-----------|---------|
| TransmitData | BE → BE | Send intermediate results between fragments |

**PTransmitDataRequest fields:**

| Field | Type | Description |
|-------|------|-------------|
| query_id | string | Query identifier |
| fragment_id | int32 | Destination fragment |
| sender_id | int32 | Sender fragment instance |
| batch_data | bytes | Serialized ColumnBatch |
| eos | bool | End-of-stream signal |

### TabletService

Used for tablet lifecycle management.

```protobuf
service TabletService {
    rpc CreateTablet (PCreateTabletRequest) returns (PCreateTabletResponse);
    rpc DropTablet (PDropTabletRequest) returns (PDropTabletResponse);
    rpc CloneTablet (PCloneTabletRequest) returns (PCloneTabletResponse);
    rpc Snapshot (PSnapshotRequest) returns (PSnapshotResponse);
    rpc AlterTablet (PAlterTabletRequest) returns (PAlterTabletResponse);
    rpc TruncateTablet (PTruncateTabletRequest) returns (PTruncateTabletResponse);
}
```

| RPC | Direction | Purpose |
|-----|-----------|---------|
| CreateTablet | FE → BE | Create a new tablet |
| DropTablet | FE → BE | Delete a tablet |
| CloneTablet | FE → BE | Replicate tablet from another BE |
| Snapshot | FE → BE | Create tablet snapshot |
| AlterTablet | FE → BE | Alter tablet schema |
| TruncateTablet | FE → BE | Clear all data in tablet |

### IngestionService

Used for bulk data loading.

```protobuf
service IngestionService {
    rpc IngestTablet (PIngestTabletRequest) returns (PIngestTabletResponse);
    rpc PublishVersion (PPublishVersionRequest) returns (PPublishVersionResponse);
}
```

| RPC | Direction | Purpose |
|-----|-----------|---------|
| IngestTablet | FE → BE | Write a batch of data to tablet |
| PublishVersion | FE → BE | Make ingested data visible |

### MutationService

Used for UPDATE and DELETE operations.

```protobuf
service MutationService {
    rpc MutateTablet (PMutateTabletRequest) returns (PMutateTabletResponse);
}
```

| RPC | Direction | Purpose |
|-----|-----------|---------|
| MutateTablet | FE → BE | Apply UPDATE/DELETE to tablet |

---

## JDBC Connection

```java
// Maven dependency
// <dependency>
//     <groupId>mysql</groupId>
//     <artifactId>mysql-connector-java</artifactId>
//     <version>8.0.33</version>
// </dependency>

import java.sql.*;

Connection conn = DriverManager.getConnection(
    "jdbc:mysql://localhost:3307/demo", "root", "");

Statement stmt = conn.createStatement();

// DDL
stmt.execute("CREATE TABLE test (id INT, val VARCHAR(50)) " +
             "DISTRIBUTED BY HASH(id) BUCKETS 2");

// DML
stmt.executeUpdate("INSERT INTO test VALUES (1, 'hello')");

// Query
ResultSet rs = stmt.executeQuery("SELECT * FROM test WHERE id = 1");
while (rs.next()) {
    System.out.println(rs.getInt("id") + ": " + rs.getString("val"));
}

conn.close();
```

---

## Error Codes

| Code | Meaning |
|------|---------|
| 0 | Success |
| 1 | General execution error |
| 1003 | Database not found |
| 1050 | Table already exists |
| 1051 | Table not found |
| 1064 | SQL syntax error |
| 1105 | Internal error |
| 2013 | Query timeout |
