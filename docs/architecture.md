# X-ADB Architecture Design

## Overview

X-ADB is a distributed MPP (Massively Parallel Processing) OLAP database implemented in pure Java. It follows a shared-nothing architecture with two main components: Frontend (FE) and Backend (BE).

```
                    ┌────────────────────────────────┐
                    │         MySQL Clients           │
                    │   (mysql-cli, JDBC, DBeaver)    │
                    └──────────────┬─────────────────┘
                                   │ MySQL Protocol
                                   ▼
┌──────────────────────────────────────────────────────────────┐
│                        Frontend (FE)                          │
│                                                              │
│  ┌─────────┐  ┌─────────┐  ┌──────────┐  ┌──────────────┐  │
│  │  MySQL   │  │   SQL   │  │ Logical  │  │   Physical   │  │
│  │  Server  │  │  Parser │  │Optimizer │  │   Planner    │  │
│  │ (Netty)  │  │(ANTLR4) │  │  (CBO)   │  │ (Fragments)  │  │
│  └─────────┘  └─────────┘  └──────────┘  └──────────────┘  │
│                                                              │
│  ┌─────────┐  ┌─────────┐  ┌──────────┐  ┌──────────────┐  │
│  │ Catalog │  │  Raft   │  │  EditLog │  │ Coordinator  │  │
│  │(Metadata)│  │Consensus│  │(Metadata │  │  (Scheduler) │  │
│  │         │  │(JRaft)  │  │ Journal) │  │              │  │
│  └─────────┘  └─────────┘  └──────────┘  └──────────────┘  │
│                                                              │
│  ┌─────────────────────────────────────────────────────────┐ │
│  │          gRPC Server (Backend Registration)              │ │
│  └─────────────────────────────────────────────────────────┘ │
└──────────────────────────────┬───────────────────────────────┘
                               │ gRPC (query_service, exchange_service,
                               │       tablet_service, ingestion_service,
                               │       mutation_service, backend_service)
            ┌──────────────────┼──────────────────┐
            ▼                  ▼                  ▼
┌───────────────────┐ ┌───────────────────┐ ┌───────────────────┐
│     BE Node 1     │ │     BE Node 2     │ │     BE Node N     │
│                   │ │                   │ │                   │
│ ┌───────────────┐ │ │ ┌───────────────┐ │ │ ┌───────────────┐ │
│ │   Pipeline    │ │ │ │   Pipeline    │ │ │ │   Pipeline    │ │
│ │   Executor    │ │ │ │   Executor    │ │ │ │   Executor    │ │
│ │  (MLFQ + WS) │ │ │ │  (MLFQ + WS) │ │ │ │  (MLFQ + WS) │ │
│ └───────────────┘ │ │ └───────────────┘ │ │ └───────────────┘ │
│ ┌───────────────┐ │ │ ┌───────────────┐ │ │ ┌───────────────┐ │
│ │   Exchange    │ │ │ │   Exchange    │ │ │ │   Exchange    │ │
│ │    Buffer     │ │ │ │    Buffer     │ │ │ │    Buffer     │ │
│ └───────────────┘ │ │ └───────────────┘ │ │ └───────────────┘ │
│ ┌───────────────┐ │ │ ┌───────────────┐ │ │ ┌───────────────┐ │
│ │    Storage    │ │ │ │    Storage    │ │ │ │    Storage    │ │
│ │   (Parquet)   │ │ │ │   (Parquet)   │ │ │ │   (Parquet)   │ │
│ │  + MemTable   │ │ │ │  + MemTable   │ │ │ │  + MemTable   │ │
│ └───────────────┘ │ │ └───────────────┘ │ │ └───────────────┘ │
└───────────────────┘ └───────────────────┘ └───────────────────┘
```

---

## Module Separation

| Module | Responsibility | Dependencies |
|--------|---------------|--------------|
| `x-adb-fe` | SQL parsing, optimization, planning, metadata, scheduling | x-adb-common, x-adb-protocol |
| `x-adb-be` | Storage engine, query execution, pipeline scheduling | x-adb-common, x-adb-protocol |
| `x-adb-common` | Shared types, expressions, schema definitions | (none) |
| `x-adb-protocol` | Protobuf/gRPC service definitions | (none) |
| `x-adb-integration-tests` | End-to-end tests | x-adb-fe, x-adb-be |

**Critical Rule**: `x-adb-fe` and `x-adb-be` are completely independent — no code dependency between them. All communication happens via gRPC.

---

## Frontend (FE) Architecture

### Query Lifecycle

```
SQL String
    │
    ▼
┌─────────────────┐
│   SqlParser     │  ANTLR4 grammar → ParsedStatement
└────────┬────────┘
         ▼
┌─────────────────┐
│    Analyzer     │  Name resolution, type checking
└────────┬────────┘
         ▼
┌─────────────────┐
│ QueryPlanner    │  Build logical plan tree (PlanNode)
└────────┬────────┘
         ▼
┌─────────────────┐
│LogicalOptimizer │  Rule-based + Cost-based optimization
│                 │  - MaterializedViewRule
│                 │  - ConstantFolding
│                 │  - PredicatePushdown
│                 │  - ColumnPruning
│                 │  - JoinReorderRule (CBO)
│                 │  - ColocateJoinRule
│                 │  - JoinTypeSelector (CBO)
│                 │  - LateMaterializationRule
└────────┬────────┘
         ▼
┌─────────────────┐
│ FragmentPlanner │  Split plan into distributed fragments
└────────┬────────┘
         ▼
┌─────────────────┐
│  PlanExecutor   │  Dispatch fragments to BEs via gRPC
│                 │  Collect results, merge, return to client
└─────────────────┘
```

### Metadata Management

- **Catalog**: Root of all metadata (databases, tables, backends)
- **Database**: Contains tables with isolation
- **Table**: Schema, partitions, distribution info, colocate groups
- **Partition**: Logical data partition, owns tablets
- **Tablet**: Data shard, has replicas on different BEs
- **Replica**: Physical copy of a tablet on a specific BE

Metadata changes are journaled via **EditLog** and replicated using **JRaft** for HA.

### Background Services

| Service | Interval | Purpose |
|---------|----------|---------|
| TabletScheduler | 5s | Manage tablet creation, clone, repair |
| TabletChecker | 20s | Detect unhealthy replicas |
| ClusterBalancer | 60s | Balance data across BEs |
| DynamicPartitionScheduler | 60s | Auto-create/drop time partitions |
| BackendDeadDetector | 10s | Detect dead BEs (30s timeout) |

---

## Backend (BE) Architecture

### Pipeline Execution Engine

The BE uses a **pipeline execution engine** with cooperative scheduling:

```
Fragment Request
    │
    ▼
┌─────────────────┐
│ PipelineBuilder │  Build operator pipelines from fragment
└────────┬────────┘
         ▼
┌─────────────────────────────────────────────────────┐
│               PipelineExecutor                       │
│                                                     │
│  ┌──────────────────────────────────────┐           │
│  │  WorkerThread Pool (N = CPU cores)   │           │
│  │                                      │           │
│  │  ┌────────┐ ┌────────┐ ┌────────┐   │           │
│  │  │Worker 0│ │Worker 1│ │Worker N│   │           │
│  │  │ (MLFQ) │ │ (MLFQ) │ │ (MLFQ) │   │           │
│  │  └────────┘ └────────┘ └────────┘   │           │
│  │                                      │           │
│  │  Work-stealing between workers       │           │
│  └──────────────────────────────────────┘           │
│                                                     │
│  Scheduling: Multi-Level Feedback Queue (MLFQ)      │
│  - Level 0: 10ms CPU quota (interactive)            │
│  - Level 1: 100ms CPU quota                         │
│  - Level 2: 1000ms CPU quota (batch)                │
│                                                     │
│  Time-sliced execution: 100ms max per slice         │
│  Non-blocking: blocked sources yield time slice     │
└─────────────────────────────────────────────────────┘
```

### Operator Model

```
Pipeline = Source → [Operator*] → Sink

Source Operators:
  - OlapScanOperator (read from tablet/parquet)
  - HashAggSourceOperator (read aggregated results)
  - SortSourceOperator (read sorted results)
  - HashJoinProbeSourceOperator (probe hash table)
  - ExchangeSourceOperator (receive from remote fragments)
  - ConcatSourceOperator (union multiple sources)

Intermediate Operators:
  - FilterOperator (predicate evaluation)
  - ProjectOperator (column projection/expression)

Sink Operators:
  - ResultCollector (final output)
  - HashAggSinkOperator (build hash aggregation)
  - SortSinkOperator (build sort buffer)
  - HashJoinBuildSinkOperator (build hash table)
  - ExchangeSinkOperator (send to remote fragments)
```

### Storage Engine

```
Tablet
  └── Rowset (version-controlled)
        └── Parquet Files
              ├── Column chunks (compressed)
              ├── Row group statistics (min/max)
              └── Page index

Write Path: INSERT → MemTable → flush → Parquet Rowset → publish version
Read Path:  Scan → MergeOnRead (MemTable + Rowsets) → filter → project
```

**Table Models:**
- `DUPLICATE_KEYS`: Append-only, keep all rows
- `UNIQUE_KEYS`: Merge-on-read deduplication by key
- `AGGREGATE_KEYS`: Pre-aggregation on write

### Data Exchange

For distributed queries (e.g., shuffle join, distributed aggregation):

```
BE 1 (Scan Fragment)                    BE 2 (Root Fragment)
┌─────────────────────┐                 ┌─────────────────────┐
│ OlapScanOperator    │                 │ExchangeSourceOperator│
│        │            │                 │        ▲             │
│        ▼            │                 │        │             │
│ ExchangeSinkOperator│──── gRPC ──────►│  ExchangeBuffer      │
│                     │  TransmitData   │                      │
└─────────────────────┘                 └──────────────────────┘
```

---

## Data Types

| Type | Description | Storage Size |
|------|-------------|-------------|
| BOOLEAN | true/false | 1 byte |
| INT | 32-bit integer | 4 bytes |
| BIGINT | 64-bit integer | 8 bytes |
| FLOAT | 32-bit IEEE 754 | 4 bytes |
| DOUBLE | 64-bit IEEE 754 | 8 bytes |
| VARCHAR | Variable-length string | variable |
| DATE | Calendar date | 4 bytes |
| TIMESTAMP | Date + time | 8 bytes |
| DECIMAL | Exact numeric | 16 bytes |

---

## Partitioning & Distribution

### Partition Strategies
- **Hash Partition**: Distribute by hash of partition column
- **Range Partition**: Distribute by value range (e.g., date ranges)
- **Dynamic Partition**: Auto-manage time-based partitions

### Distribution (within partition)
- **Hash Distribution**: Data distributed across tablets by hash of distribution column
- **Colocate Groups**: Tables in the same group share distribution → enables local join

---

## High Availability

### FE HA
- Raft-based consensus (JRaft) for metadata replication
- Leader/Follower/Observer roles
- EditLog journaling for metadata changes
- Checkpoint/Image for fast recovery

### Data HA
- Multi-replica (configurable per table)
- Automatic replica repair via TabletScheduler
- Clone from healthy replicas on tablet failure
- Backend dead detection with automatic failover

---

## Key Design Decisions

1. **Pure Java**: Unified FE + BE language simplifies development and deployment
2. **Parquet Storage**: Open format, battle-tested compression, predicate pushdown
3. **Pipeline Engine**: Cooperative scheduling avoids thread-per-query overhead
4. **MLFQ Scheduling**: Fair resource sharing, prevents long queries from starving short ones
5. **Non-blocking Exchange**: Exchange sources yield when blocked, preventing deadlocks
6. **gRPC**: Efficient binary protocol with streaming support for data exchange
7. **MySQL Protocol**: Zero-cost adoption for existing MySQL ecosystem tools
