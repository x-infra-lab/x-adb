# Development Guide

## Project Layout

```
x-adb/
├── pom.xml                         # Parent POM (dependency management)
├── x-adb-common/                   # Shared types and utilities
│   └── src/main/java/.../common/
│       ├── exception/              # AnalysisException, MetaException, etc.
│       ├── expr/                   # Expression AST (Expr, BinaryExpr, etc.)
│       ├── schema/                 # TableSchema, ColumnDefinition, KeysType
│       ├── serde/                  # ColumnBatchSerializer
│       └── type/                   # DataType, ColumnBatch, ColumnVector
│
├── x-adb-protocol/                 # gRPC/Protobuf definitions
│   └── src/main/proto/xadb/
│       ├── common.proto            # Shared types (PDataType, PExpr, etc.)
│       ├── backend_service.proto   # Register, Heartbeat
│       ├── query_service.proto     # ExecuteFragment, CancelFragment
│       ├── exchange_service.proto  # TransmitData (inter-BE shuffle)
│       ├── tablet_service.proto    # CreateTablet, DropTablet, etc.
│       ├── ingestion_service.proto # IngestTablet, PublishVersion
│       ├── mutation_service.proto  # MutateTablet (UPDATE/DELETE)
│       ├── editlog.proto           # Metadata journal entries
│       └── metadata_image.proto    # Metadata snapshot format
│
├── x-adb-fe/                       # Frontend node
│   └── src/main/java/.../fe/
│       ├── FEServerMain.java       # Entry point
│       ├── catalog/                # Metadata objects (Database, Table, etc.)
│       ├── coordinator/            # Query execution coordinator
│       ├── editlog/                # Metadata journal
│       ├── grpc/                   # gRPC server + BE client
│       ├── mysql/                  # MySQL protocol server (Netty)
│       ├── optimizer/              # Query optimizer rules
│       ├── parser/                 # SQL parser (ANTLR4)
│       ├── persistence/            # Checkpoint/Image
│       ├── planner/                # Logical/physical plan nodes
│       ├── raft/                   # Raft consensus for HA
│       └── server/                 # Server lifecycle
│
├── x-adb-be/                       # Backend node
│   └── src/main/java/.../be/
│       ├── BEServerMain.java       # Entry point
│       ├── execution/
│       │   ├── pipeline/           # Pipeline execution engine
│       │   │   ├── PipelineExecutor.java      # Worker pool + MLFQ
│       │   │   ├── PipelineBuilder.java       # Fragment → pipelines
│       │   │   ├── PipelineTask.java          # Execution unit
│       │   │   ├── Pipeline.java              # Source → Ops → Sink
│       │   │   ├── MLFQTaskQueue.java         # Multi-level queue
│       │   │   ├── ExchangeBuffer.java        # Cross-fragment data
│       │   │   ├── MemoryTracker.java         # Memory accounting
│       │   │   ├── SpillManager.java          # Disk spill
│       │   │   └── operator/                  # All operators
│       │   ├── LocalAggregator.java
│       │   └── LocalJoinExecutor.java
│       ├── grpc/                   # gRPC service implementations
│       ├── server/                 # Backend server + config
│       └── storage/
│           ├── tablet/             # TabletManager, TabletMeta, Rowset
│           ├── memtable/           # Write buffer
│           ├── parquet/            # Parquet read/write
│           └── compaction/         # Background compaction
│
└── x-adb-integration-tests/        # End-to-end test suite
    └── src/test/java/.../tests/
        └── EndToEndTest.java       # 95 tests covering full SQL lifecycle
```

---

## Building

```bash
# Full build
mvn clean install -DskipTests

# Single module
mvn clean install -pl x-adb-be -am    # -am includes dependencies

# Generate protobuf stubs (happens automatically in build)
mvn generate-sources -pl x-adb-protocol
```

---

## Running Locally

### Single-node development setup

Terminal 1 — FE:
```bash
mvn exec:java -pl x-adb-fe \
  -Dexec.mainClass="io.github.xinfra.lab.adb.fe.FEServerMain" \
  -Dexec.args="3307 50051"
```

Terminal 2 — BE:
```bash
mvn exec:java -pl x-adb-be \
  -Dexec.mainClass="io.github.xinfra.lab.adb.be.BEServerMain" \
  -Dexec.args="--be-host localhost --be-port 9091 --fe-host localhost --fe-port 50051"
```

Terminal 3 — Client:
```bash
mysql -h 127.0.0.1 -P 3307 -u root
```

---

## Testing

### Test Categories

| Level | Module | Command | Coverage |
|-------|--------|---------|----------|
| Unit | x-adb-fe | `mvn test -pl x-adb-fe` | Parser, optimizer, planner |
| Unit | x-adb-be | `mvn test -pl x-adb-be` | Pipeline, storage, operators |
| Integration | x-adb-integration-tests | `mvn test -pl x-adb-integration-tests` | Full SQL lifecycle (95 tests) |

### Running Specific Tests

```bash
# Single test method
mvn test -pl x-adb-integration-tests -Dtest="EndToEndTest#testSimpleSelect"

# Multiple tests
mvn test -pl x-adb-integration-tests \
  -Dtest="EndToEndTest#testSimpleSelect+testAggregation+testJoin"

# With debug output
mvn test -pl x-adb-integration-tests -Dtest="EndToEndTest#testSimpleSelect" \
  -Dorg.slf4j.simpleLogger.defaultLogLevel=debug
```

### Integration Test Architecture

`EndToEndTest` starts:
- 1 FE server (random ports)
- 2 BE servers (random ports)
- Runs all tests sequentially with `@TestMethodOrder(OrderAnnotation.class)`

---

## Adding a New SQL Feature

### Example: Adding a new aggregate function `MEDIAN(col)`

1. **Grammar** — Add to `MySQL.g4`:
   ```antlr
   aggregateFunction: ... | MEDIAN '(' expression ')' ;
   ```

2. **Parser** — Handle in `AstBuilder.java`:
   ```java
   @Override
   public Expr visitMedianFunction(MySQLParser.MedianFunctionContext ctx) {
       return new FunctionCallExpr("MEDIAN", visit(ctx.expression()));
   }
   ```

3. **Planner** — Create plan node or reuse `AggregateNode` with new function

4. **Optimizer** — No changes needed if standard aggregation

5. **Protocol** — Add to `PAggFunction` handling (already generic)

6. **BE Execution** — Implement in `HashAggSinkOperator` accumulator logic

7. **Test** — Add test in `EndToEndTest`:
   ```java
   @Test @Order(XX)
   void testMedian() { ... }
   ```

---

## Adding a New Operator

### Example: Adding `TopNOperator`

1. **Create operator class** in `x-adb-be/.../pipeline/operator/`:
   ```java
   public class TopNSinkOperator implements SinkOperator {
       // Build sorted buffer, keep only top N
   }
   public class TopNSourceOperator implements SourceOperator {
       // Emit sorted results
   }
   ```

2. **Register in PipelineBuilder** — Handle the corresponding plan node type:
   ```java
   if (hasTopN) {
       Pipeline sortPipeline = buildTopNPipeline(...);
       pipelines.add(sortPipeline);
   }
   ```

3. **Fragment planning** — Ensure FE generates appropriate fragment request fields

---

## Adding a New gRPC Service

1. **Define proto** in `x-adb-protocol/src/main/proto/xadb/new_service.proto`

2. **Rebuild** to generate Java stubs:
   ```bash
   mvn generate-sources -pl x-adb-protocol
   ```

3. **Implement server** in BE:
   ```java
   public class NewServiceImpl extends NewServiceGrpc.NewServiceImplBase { ... }
   ```

4. **Register** in `BackendServer.java`:
   ```java
   serverBuilder.addService(new NewServiceImpl(...));
   ```

5. **Create client** in FE `BeClient.java`:
   ```java
   public NewResponse callNew(NewRequest request) { ... }
   ```

---

## Debugging

### Enable Debug Logging

In `logback.xml` (or via system property):
```xml
<logger name="io.github.xinfra.lab.adb" level="DEBUG"/>
```

Specific areas:
```xml
<!-- Pipeline execution -->
<logger name="io.github.xinfra.lab.adb.be.execution.pipeline" level="DEBUG"/>
<!-- SQL parsing -->
<logger name="io.github.xinfra.lab.adb.fe.parser" level="DEBUG"/>
<!-- gRPC communication -->
<logger name="io.github.xinfra.lab.adb.fe.grpc" level="DEBUG"/>
```

### Common Issues

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| Query timeout | Pipeline deadlock | Check ExchangeBuffer, blocked sources |
| NPE in Coordinator | Table/DB not found | Verify metadata state |
| Protobuf mismatch | Stale generated code | `mvn clean generate-sources` |
| Test flakiness | Port conflicts | Tests use random ports, check leaks |

### IDE Setup (IntelliJ IDEA)

1. Import as Maven project
2. Mark `x-adb-protocol/target/generated-sources/protobuf` as Generated Sources Root
3. Install ANTLR4 plugin for grammar highlighting
4. Run `FEServerMain` and `BEServerMain` with appropriate args

---

## Code Conventions

- Java 11 language level
- No Lombok (explicit code preferred)
- SLF4J for logging (never `System.out`)
- JUnit 5 + AssertJ for tests
- Protobuf field names: `snake_case`
- Java class names: `PascalCase`
- Java methods: `camelCase`
- Constants: `UPPER_SNAKE_CASE`

---

## Architecture Invariants

These rules must be maintained at all times:

1. **FE and BE are independent** — no compile-time dependency between modules
2. **Metadata lives in FE only** — BE receives needed info in gRPC requests
3. **Pipeline workers are never blocked** — sources must yield when data isn't ready
4. **Protobuf is the contract** — all FE↔BE communication goes through proto definitions
5. **Tests must pass** — 95 integration tests, 0 failures is the merge bar
