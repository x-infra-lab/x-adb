# X-ADB Internal Design Document

This document covers the internal design decisions and implementation details of X-ADB.

---

## 1. Storage Engine

### 1.1 Data Model

```
Database
  └── Table (schema, keys_type, distribution_info)
        └── Partition (range-based or single)
              └── Tablet (data shard, replication unit)
                    └── Replica (physical copy on a BE)
                          ├── MemTable (in-memory write buffer)
                          └── Rowset[] (immutable Parquet files, versioned)
```

### 1.2 Write Path

```
INSERT/STREAM LOAD
    │
    ▼
┌────────────┐
│ FE: Parse  │  Determine target tablets by hash(distribution_key)
│ & Route    │
└─────┬──────┘
      │ gRPC IngestTablet
      ▼
┌────────────┐
│BE: MemTable│  In-memory columnar buffer (sorted by key for unique tables)
└─────┬──────┘
      │ flush (on size threshold or commit)
      ▼
┌────────────┐
│  Parquet   │  Write as immutable Rowset file
│  Rowset    │  Version assigned
└─────┬──────┘
      │ PublishVersion
      ▼
┌────────────┐
│  Visible   │  Data becomes queryable at this version
└────────────┘
```

### 1.3 Read Path

```
SELECT query
    │
    ▼
┌──────────────────┐
│  MergeOnRead     │  Merge MemTable + all visible Rowsets
│  Scanner         │  For UNIQUE_KEYS: last-write-wins by key
└─────┬────────────┘
      │
      ▼
┌──────────────────┐
│  Parquet Reader  │  Column pruning, predicate pushdown
│  + Filter        │  Uses row group statistics for skip
└─────┬────────────┘
      │
      ▼
┌──────────────────┐
│  ColumnBatch     │  Vectorized output (columnar format)
└──────────────────┘
```

### 1.4 Compaction

Background compaction merges small Rowsets into larger ones:

- **Reduce read amplification**: Fewer files to scan
- **Merge deletes**: Remove tombstoned rows
- **Optimize unique keys**: Deduplicate overwritten rows

Scheduler: `CompactionScheduler` → `CompactionManager` → merge Parquet files

### 1.5 MVCC

Each write creates a new version. Reads use a snapshot version:
- Version monotonically increases per tablet
- `PublishVersion` makes a write visible
- Readers see only committed versions ≤ their snapshot

---

## 2. Query Optimizer

### 2.1 Optimization Rules (Applied in Order)

| # | Rule | Type | Purpose |
|---|------|------|---------|
| 1 | MaterializedViewRule | Logical | Rewrite query to use MV if applicable |
| 2 | ConstantFolding | Logical | Evaluate constant expressions at plan time |
| 3 | PredicatePushdown | Logical | Push filters closer to scan |
| 4 | ColumnPruning | Logical | Remove unused columns from scan |
| 5 | JoinReorderRule | CBO | Reorder joins by estimated cost |
| 6 | ColocateJoinRule | Physical | Use local join for colocated tables |
| 7 | JoinTypeSelector | CBO | Choose broadcast vs shuffle join |
| 8 | LateMaterializationRule | Physical | Defer column reads until after filter |

### 2.2 Cost-Based Optimization (CBO)

The `CostModel` uses table/column statistics to estimate:
- **Cardinality**: Number of rows after filter
- **Selectivity**: Fraction of rows passing a predicate
- **Join cost**: Hash build + probe cost for different join orders

Statistics are collected via `ANALYZE TABLE` and stored in `ColumnStatistics`:
- NDV (number of distinct values)
- Min/Max values
- Null count
- Row count

### 2.3 Join Strategies

| Strategy | When Used | Mechanism |
|----------|-----------|-----------|
| Broadcast Join | Small build side (< threshold) | Replicate build table to all scan nodes |
| Shuffle Join | Large tables | Hash-partition both sides by join key |
| Colocate Join | Same colocate group + same dist key | Local join, no network |

### 2.4 Materialized Views

```sql
CREATE MATERIALIZED VIEW mv_sales AS
SELECT category, SUM(amount), COUNT(*)
FROM sales
GROUP BY category;
```

The optimizer automatically rewrites queries to use MVs when:
- MV covers all required columns
- MV grouping is compatible with query grouping
- Query predicates are satisfiable from MV

---

## 3. Fragment Planning

### 3.1 Fragment Types

| Type | Purpose | Location |
|------|---------|----------|
| SCAN | Read data from tablets | BE owning the tablet |
| ROOT | Merge/aggregate results | BE chosen by FE |

### 3.2 Distributed Aggregation

Two-phase aggregation for distributed queries:

```
Phase 1 (on each BE):        Phase 2 (on root BE):
┌──────────────┐             ┌──────────────────┐
│  Scan        │             │ ExchangeSource   │
│  + Filter    │             │     ↓            │
│     ↓        │  ────────►  │ Final Aggregate  │
│ Partial Agg  │  exchange   │     ↓            │
│     ↓        │             │ ResultCollector  │
│ ExchangeSink │             └──────────────────┘
└──────────────┘
```

### 3.3 Fragment Instance Assignment

For each scan fragment:
1. Find target table → partitions → tablets
2. For each tablet, find a healthy replica
3. Group replicas by BE host
4. Create one fragment instance per BE, with its tablet scan ranges

---

## 4. Pipeline Execution Engine

### 4.1 Design Principles

- **No thread-per-query**: Fixed worker thread pool shared by all queries
- **Cooperative scheduling**: Tasks voluntarily yield after time slice
- **Non-blocking**: Blocked tasks yield immediately, don't hold workers
- **Work stealing**: Idle workers steal tasks from busy workers

### 4.2 MLFQ (Multi-Level Feedback Queue)

Three priority levels with exponentially increasing CPU quotas:

```
Level 0: 10ms quota   ← New tasks start here (interactive)
Level 1: 100ms quota  ← Demoted after consuming L0 quota
Level 2: 1000ms quota ← Long-running tasks (batch)
```

Higher-priority tasks are executed first. Tasks that consume their quota are demoted. This ensures:
- Short queries get low latency
- Long queries still make progress but don't starve others

### 4.3 Pipeline Construction

The `PipelineBuilder` converts a fragment request into a DAG of pipelines:

```
Example: SELECT city, COUNT(*) FROM users WHERE age > 25 GROUP BY city

Pipeline 0 (scan → agg build):
  Source: OlapScanOperator (tablet scan + predicate)
  Operators: [FilterOperator, ProjectOperator]
  Sink: HashAggSinkOperator

Pipeline 1 (agg read → result):
  Source: HashAggSourceOperator
  Operators: []
  Sink: ResultCollector

Dependency: Pipeline 1 depends on Pipeline 0
```

### 4.4 Exchange Mechanism

For multi-fragment queries, data flows between BEs:

**Sender side (ExchangeSinkOperator):**
1. Partition output batch by hash of partition column
2. Send each partition to its target BE via gRPC `TransmitData`
3. Send EOS (end-of-stream) when done

**Receiver side (ExchangeSourceOperator):**
1. Register in ExchangeBuffer with expected sender count
2. Poll for batches (non-blocking, 10ms timeout)
3. If no data available, signal `blocked` and yield
4. Finish when all senders have sent EOS and buffer is empty

**Key invariant**: ExchangeSourceOperator is non-blocking. When no data is available, it yields the worker thread instead of spinning, preventing deadlocks.

### 4.5 Memory Management

- `MemoryTracker`: Per-query memory accounting
- `SpillManager`: Spill to disk when memory limit reached
- Aggregation and sort operators support spill

---

## 5. Transaction Model

### 5.1 Write Transactions

X-ADB uses a simple MVCC model:
1. FE assigns a transaction ID
2. Data is written to BE (IngestTablet) under txn_id
3. FE issues PublishVersion to make data visible
4. Readers see a consistent snapshot

### 5.2 Isolation Level

- **Read Committed**: Queries see all committed data at query start time
- No cross-query transaction support (each statement is auto-committed)

---

## 6. High Availability

### 6.1 FE HA via Raft

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│  FE Leader   │────►│ FE Follower  │────►│ FE Observer  │
│              │     │              │     │  (read-only) │
│ Accepts DDL  │     │ Can be       │     │              │
│ & DML        │     │ elected      │     │              │
└──────────────┘     └──────────────┘     └──────────────┘
        │
        ▼
┌──────────────┐
│   EditLog    │  All metadata ops journaled
│  + Raft      │  Replicated to followers
│  Consensus   │  Checkpoint for recovery
└──────────────┘
```

Components:
- `FERaftService`: Raft group management
- `CatalogStateMachine`: Apply committed entries to Catalog
- `RaftEditLog`: Write EditLog entries via Raft
- `LeaderForwarder`: Forward DDL from follower to leader
- `CheckpointManager`: Periodic metadata snapshot

### 6.2 Data HA

- Configurable replication factor per table (default: 3)
- `TabletScheduler` handles:
  - Clone: replicate under-replicated tablets
  - Repair: re-clone from healthy replica on failure
  - Decommission: migrate before planned removal
- `TabletChecker` periodically validates replica health
- `BackendDeadDetector` triggers repair on BE failure

---

## 7. Resource Management

### 7.1 Query Throttling

`QueryThrottler` limits concurrent queries per resource group:
- Prevents overload on limited pipeline workers
- Queues excess queries, fails after timeout

### 7.2 Resource Groups

```java
ResourceGroup group = new ResourceGroup("analytics",
    maxConcurrency: 16,
    memoryLimit: "8GB",
    cpuWeight: 80);
```

Queries are assigned to resource groups and compete for resources within their group.

---

## 8. Cluster Management

### 8.1 Backend Lifecycle

```
BE Start → Register(host, port) → Heartbeat loop (5s interval)
                                         │
                                    Report: tablet_count,
                                           used_capacity,
                                           total_capacity
```

### 8.2 Cluster Balancing

`ClusterBalancer` runs every 60s:
1. Compute average tablet count per BE
2. Identify overloaded/underloaded BEs
3. Schedule tablet migrations (clone + drop)

### 8.3 Dynamic Partitions

`DynamicPartitionScheduler` auto-manages time-based partitions:
- Create future partitions ahead of time
- Drop old partitions past retention

---

## 9. Wire Format

### 9.1 ColumnBatch Serialization

Data between FE and BE is exchanged as `ColumnBatch`:

```
ColumnBatch:
  - rowCount: int
  - columns: ColumnVector[]
      - dataType: enum
      - nullBitmap: byte[]
      - data: type-specific array (int[], long[], byte[][], etc.)
```

Serialized via `ColumnBatchSerializer` → byte[] → wrapped in Protobuf `PColumnBatchData`.

### 9.2 Expression Serialization

Filter predicates are serialized as `PExpr` (recursive protobuf message):

```
PExpr = oneOf {
    PColumnRef       → column reference
    PLiteral         → constant value
    PBinaryExpr      → binary operation (AND, OR, =, <, ...)
    PUnaryExpr       → unary operation (NOT, -)
    PIsNullExpr      → IS NULL / IS NOT NULL
    PFunctionCallExpr → function call (COUNT, SUM, ...)
    PInListExpr      → IN (...) / NOT IN (...)
    PLikeExpr        → LIKE / NOT LIKE
    PCaseExpr        → CASE WHEN ... END
    PCastExpr        → CAST(expr AS type)
}
```

Serialization: `ExprSerializer` (Java Expr → PExpr protobuf)
Evaluation: `ExprEvaluator` (evaluate PExpr against ColumnBatch)
