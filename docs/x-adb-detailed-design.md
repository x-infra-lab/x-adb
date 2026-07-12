# x-adb 详细设计文档

> 生产级 MPP OLAP 分析型数据库，纯 Java 实现，Parquet 列式存储。

---

## 一、行业调研与架构选型

### 1.1 主流 OLAP 系统架构对比

| 系统 | 架构 | 存储格式 | 存算分离 | 语言 |
|------|------|---------|---------|------|
| Apache Doris | Shared-Nothing MPP (3.0 后支持存算分离) | 自研列式 (Rowset/Segment) | ✅ (3.0+) | Java(FE) + C++(BE) |
| StarRocks | Shared-Nothing + Shared-Data 双模 | 自研列式 (Segment) | ✅ | Java(FE) + C++(BE) |
| ClickHouse | Shared-Nothing / Cloud 版存算分离 | 自研 (MergeTree) | ✅ (Cloud) | C++ |
| Snowflake | Multi-Cluster Shared Data | 自研 Micro-Partition | ✅ | C++/Java |
| BigQuery | Serverless | 自研 Capacitor | ✅ | C++/Java |
| Redshift | Shared-Nothing → RA3 混合 | 自研列式 (1MB Block) | ✅ (RA3) | C++ |
| Databricks | Lakehouse | Parquet (Delta Lake) | ✅ | Scala/C++ |
| Presto/Trino | 纯计算引擎 | Parquet/ORC | ✅ | Java |
| Greenplum | Shared-Nothing MPP | 行存 + 列存 | ❌ | C |

### 1.2 行业演进脉络

```
第一代 (2010年前)          第二代 (2012-2018)           第三代 (2019-至今)
纯 Shared-Nothing MPP  →  云原生存算分离             →  双模 / Lakehouse
Greenplum, Redshift        Snowflake, BigQuery           StarRocks 双模
                           Druid, Pinot                  Doris 3.0 存算分离
                                                         ClickHouse Cloud
```

### 1.3 x-adb 架构选型

**Shared-Nothing MPP 优先**，对标 Apache Doris 的演进路线。

| 决策点 | 选型 | 理由 |
|--------|------|------|
| 整体架构 | Shared-Nothing MPP | 本地 IO 性能最优；架构成熟可验证；后续可演进到存算分离 |
| 存储格式 | Apache Parquet | 开放格式，生态广泛；parquet-java 库成熟；谓词下推、列裁剪开箱即用 |
| 实现语言 | 纯 Java (FE + BE) | 统一技术栈降低维护成本；JVM 生态丰富 |
| 通信协议 | gRPC | 高性能 RPC；原生支持流式传输；跨语言兼容 |
| 客户端协议 | MySQL Protocol | 生态兼容性最广；大量现有工具可直接使用 |

---

## 二、整体架构

### 2.1 架构总览

```
                         ┌───────────────────────────────────┐
                         │          Client Layer              │
                         │    MySQL Protocol / JDBC Driver    │
                         └─────────────┬─────────────────────┘
                                       │
           ┌───────────────────────────▼────────────────────────────┐
           │                    FE Cluster                          │
           │  ┌──────────┐   ┌──────────┐   ┌──────────┐           │
           │  │ FE Leader │   │FE Follower│  │FE Observer│          │
           │  │           │◄──┤  (选举)   │  │  (只读)   │          │
           │  └──────────┘   └──────────┘   └──────────┘           │
           │                                                        │
           │  职责: SQL 解析 · 查询规划 · 元数据管理 · 查询调度       │
           │  元数据共识: EditLog + Raft (替代 BDB-JE)               │
           └───────────────────────────┬────────────────────────────┘
                                       │ gRPC
           ┌───────────────────────────▼────────────────────────────┐
           │                    BE Cluster                          │
           │  ┌──────────┐   ┌──────────┐   ┌──────────┐           │
           │  │   BE #1  │   │   BE #2  │   │   BE #N  │           │
           │  │          │   │          │   │          │           │
           │  │ Storage  │   │ Storage  │   │ Storage  │           │
           │  │  Engine  │   │  Engine  │   │  Engine  │           │
           │  │    +     │   │    +     │   │    +     │           │
           │  │Execution │   │Execution │   │Execution │           │
           │  │  Engine  │   │  Engine  │   │  Engine  │           │
           │  │    +     │   │    +     │   │    +     │           │
           │  │  Local   │   │  Local   │   │  Local   │           │
           │  │  Disk    │   │  Disk    │   │  Disk    │           │
           │  └──────────┘   └──────────┘   └──────────┘           │
           │                                                        │
           │  职责: 数据存储 · 查询执行 · Compaction · 副本管理       │
           │  存储: 本地磁盘 Parquet 文件 · 多副本                    │
           └────────────────────────────────────────────────────────┘
```

### 2.2 角色职责

| 角色 | 职责 | 状态 |
|------|------|------|
| **FE Leader** | 元数据写入；EditLog 复制；Checkpoint 生成；查询规划与调度 | 有状态（元数据） |
| **FE Follower** | 参与 Leader 选举；回放 EditLog 维护元数据副本；代理读查询 | 有状态（元数据副本） |
| **FE Observer** | 不参与选举；从 Leader 同步元数据；水平扩展读吞吐 | 有状态（元数据副本） |
| **BE** | 存储 Tablet 数据（Parquet 文件）；执行查询 Fragment；Compaction；副本修复 | 有状态（数据） |

### 2.3 核心设计原则

1. **Shared-Nothing**：每个 BE 独立管理本地磁盘上的数据分片，无共享存储依赖。
2. **多副本可靠性**：每个 Tablet 默认 3 副本，分布在不同 BE 上，写入采用 Quorum 协议。
3. **MPP 并行执行**：查询计划切分为 Fragment，分发到多个 BE 并行执行，充分利用所有节点的 CPU 和 IO。
4. **数据本地性**：Scan Fragment 优先调度到数据所在的 BE，避免跨节点数据传输。
5. **存储计算一体**：BE 同时承担存储和计算，查询执行时直接从本地磁盘读取。

---

## 三、数据模型

### 3.1 层次结构

```
Catalog (目录)
  └── Database (数据库)
        └── Table (表)
              ├── Schema: 列定义、排序键、表模型
              ├── PartitionInfo: 分区策略
              └── Partition (分区)
                    ├── DistributionInfo: 分桶策略
                    └── Tablet (分片，数据管理最小单元)
                          ├── Replica #1 on BE-A (Leader Replica)
                          ├── Replica #2 on BE-B
                          └── Replica #3 on BE-C
```

### 3.2 表模型

x-adb 支持三种表模型（与 Doris 一致）：

| 模型 | 特点 | 适用场景 |
|------|------|---------|
| **Duplicate Key** | 数据原样存储，不做去重或聚合 | 明细数据、日志分析 |
| **Unique Key** | 按主键去重，保留最新一行 | 用户画像、订单数据 |
| **Aggregate Key** | 按 Key 列预聚合 Value 列 | 指标汇总、报表 |

### 3.3 分区与分桶

**分区 (Partition)** — 第一层逻辑划分：

| 类型 | 语法 | 适用场景 |
|------|------|---------|
| Range 分区 | `PARTITION BY RANGE(dt)` | 时序数据（按天/月分区） |
| List 分区 | `PARTITION BY LIST(region)` | 离散维度（按地区/类别） |
| 无分区 | 不指定 | 小表、维度表 |

**分桶 (Bucket)** — 第二层物理划分：

| 类型 | 算法 | 特点 |
|------|------|------|
| Hash 分桶 | `crc32(bucket_columns) % bucket_count` | 相同 Key 保证在同一 Tablet，支持分桶裁剪和 Colocate Join |
| Random 分桶 | 随机分配 | 适合无特定查询模式的场景 |

每个分桶对应一个物理 Tablet。每个 Tablet 在多个 BE 上维护多个副本。

**建表示例**：

```sql
CREATE TABLE user_behavior (
    user_id       BIGINT,
    item_id       BIGINT,
    category_id   INT,
    behavior_type VARCHAR(16),
    ts            TIMESTAMP,
    dt            DATE
)
DUPLICATE KEY(user_id, ts)
PARTITION BY RANGE(dt) (
    PARTITION p20240101 VALUES LESS THAN ('2024-01-02'),
    PARTITION p20240102 VALUES LESS THAN ('2024-01-03')
)
DISTRIBUTED BY HASH(user_id) BUCKETS 16
PROPERTIES (
    "replication_num" = "3",
    "storage.compression" = "zstd",
    "storage.sort_keys" = "user_id, ts"
);
```

### 3.4 Tablet 大小规划

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| 单 Tablet 大小 | 1GB - 10GB | 过小导致元数据膨胀，过大影响并行度 |
| 单分区分桶数 | 根据数据量估算 | `分桶数 = 分区数据量 / 单 Tablet 目标大小` |
| 单 BE Tablet 上限 | ~20,000 | 超过后元数据管理和心跳汇报开销显著 |
| 每千万 Tablet FE 内存 | ~100GB | FE 元数据全内存，需提前规划 |

---

## 四、FE 详细设计

### 4.1 FE 内部架构

```
┌────────────────────────────────────────────────────────────────┐
│                          FE Node                               │
│                                                                │
│  ┌───────────────┐                                             │
│  │ MySQL Server  │◄── Client JDBC/MySQL CLI                    │
│  │ (Netty)       │                                             │
│  └──────┬────────┘                                             │
│         │                                                      │
│  ┌──────▼────────┐  ┌──────────────┐  ┌──────────────────────┐ │
│  │    Parser     │  │   Analyzer   │  │     Optimizer         │ │
│  │   (ANTLR4)   │──▶│ (语义分析)   │──▶│ (RBO + CBO)          │ │
│  └──────────────┘  └──────────────┘  └──────────┬───────────┘ │
│                                                  │             │
│  ┌───────────────────────────────────────────────▼───────────┐ │
│  │                    Coordinator                            │ │
│  │  ┌──────────────┐  ┌────────────────┐  ┌──────────────┐  │ │
│  │  │   Physical   │  │   Fragment     │  │   Query      │  │ │
│  │  │   Planner    │  │   Planner      │  │   Scheduler  │  │ │
│  │  └──────────────┘  └────────────────┘  └──────────────┘  │ │
│  └──────────────────────────────────────────────────────────┘ │
│                                                                │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │                 Metadata Manager                         │  │
│  │  ┌────────┐  ┌──────────┐  ┌──────────┐  ┌───────────┐  │  │
│  │  │Catalog │  │EditLog   │  │Checkpoint│  │  Tablet   │  │  │
│  │  │Manager │  │Manager   │  │Manager   │  │ Scheduler │  │  │
│  │  └────────┘  └──────────┘  └──────────┘  └───────────┘  │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │                 Consensus Layer                           │  │
│  │            Raft (JRaft / 自研)                             │  │
│  │  EditLog 复制 · Leader 选举 · 成员变更                      │  │
│  └──────────────────────────────────────────────────────────┘  │
│                                                                │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │                 gRPC Client                               │  │
│  │        与 BE 集群通信（Fragment 分发、心跳等）                │  │
│  └──────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────┘
```

### 4.2 元数据管理

#### 4.2.1 内存中的元数据

FE 的所有元数据**完全保存在内存中**，提供微秒级访问。核心数据结构：

```java
public class Catalog {
    // 全局唯一 ID 生成器
    private final AtomicLong nextId = new AtomicLong(0);

    // Database 管理
    private final Map<String, Database> nameToDb = new ConcurrentHashMap<>();
    private final Map<Long, Database> idToDb = new ConcurrentHashMap<>();

    // BE 节点管理
    private final Map<Long, Backend> idToBackend = new ConcurrentHashMap<>();

    // 全局事务管理
    private final GlobalTransactionManager txnManager;

    // EditLog
    private final EditLog editLog;
}

public class Database {
    private final long id;
    private final String name;
    private final Map<String, Table> nameToTable = new ConcurrentHashMap<>();
    private final Map<Long, Table> idToTable = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
}

public class Table {
    private final long id;
    private final String name;
    private final TableSchema schema;          // 列定义
    private final KeysType keysType;           // DUPLICATE / UNIQUE / AGGREGATE
    private final PartitionInfo partitionInfo;
    private final DistributionInfo defaultDistributionInfo;
    private final Map<Long, Partition> idToPartition = new ConcurrentHashMap<>();
}

public class Partition {
    private final long id;
    private final String name;
    private final DistributionInfo distributionInfo;
    private final Map<Long, Tablet> idToTablet = new ConcurrentHashMap<>();
    // 有序的 Tablet 列表，下标 = bucket index
    private final List<Tablet> tablets = new ArrayList<>();
}

public class Tablet {
    private final long id;
    private final List<Replica> replicas = new ArrayList<>();

    // 获取各状态的副本
    public List<Replica> getHealthyReplicas() { ... }
    public Replica findReplicaOnBackend(long backendId) { ... }
}

public class Replica {
    private final long id;
    private final long tabletId;
    private final long backendId;       // 所在 BE 节点
    private long version;                // 当前数据版本
    private long dataSize;               // 数据大小
    private long rowCount;               // 行数
    private ReplicaState state;          // NORMAL, CLONE, DECOMMISSION
    private long lastFailedVersion;      // 最后失败的版本号
    private long lastSuccessVersion;     // 最后成功的版本号
}
```

#### 4.2.2 EditLog 持久化

所有元数据变更操作都通过 EditLog 持久化和跨 FE 同步。

**设计要点**：
- 每个元数据变更操作序列化为一条日志条目（`EditLogEntry`）
- Leader FE 先修改内存元数据，再将 EditLogEntry 写入 Raft Log
- Raft 协议保证日志复制到多数 Follower
- Follower/Observer 回放日志更新本地内存元数据

```java
// EditLog 操作类型枚举
public enum EditLogOpType {
    // Database
    OP_CREATE_DB,
    OP_DROP_DB,
    OP_ALTER_DB,

    // Table
    OP_CREATE_TABLE,
    OP_DROP_TABLE,
    OP_ALTER_TABLE,
    OP_SCHEMA_CHANGE,

    // Partition
    OP_ADD_PARTITION,
    OP_DROP_PARTITION,

    // Tablet & Replica
    OP_UPDATE_REPLICA,
    OP_DELETE_REPLICA,
    OP_BATCH_DELETE_REPLICA,

    // Backend
    OP_ADD_BACKEND,
    OP_DROP_BACKEND,
    OP_UPDATE_BACKEND,

    // Transaction
    OP_BEGIN_TXN,
    OP_COMMIT_TXN,
    OP_ABORT_TXN,
    OP_PUBLISH_VERSION,

    // Timestamp (心跳检测 Follower 延迟)
    OP_TIMESTAMP,
}

// 单条日志条目
public class EditLogEntry {
    private final long logId;          // 全局递增的日志 ID
    private final EditLogOpType opType;
    private final byte[] data;         // 序列化后的操作内容 (Protobuf)
    private final long timestamp;
}

public class EditLog {
    private final RaftClient raftClient;
    private final AtomicLong nextLogId = new AtomicLong(0);

    /**
     * 写入一条日志：
     * 1. 序列化操作数据
     * 2. 通过 Raft 协议写入多数节点
     * 3. Raft commit 后返回成功
     * 
     * 如果 Raft 写入失败（无法达成多数），抛异常，上层回滚内存操作。
     */
    public void logEdit(EditLogOpType opType, Writable data) throws MetaException { ... }

    /**
     * 回放日志：Follower/Observer 收到 Raft 日志后调用。
     * 根据 opType 分派到对应的 replay 方法。
     */
    public void replayEditLog(EditLogEntry entry) { ... }
}
```

#### 4.2.3 Checkpoint (Image) 机制

当 EditLog 积累到一定数量后，生成元数据快照（Image），用于加速 FE 启动和限制日志回放量。

```
meta_dir/
├── raft/               # Raft 日志和状态
│   └── ...
├── image/
│   ├── image.12345     # 最新的元数据快照 (logId=12345)
│   ├── image.ckpt      # 正在写入的快照 (写完后重命名)
│   ├── VERSION          # cluster_id + token
│   └── ROLE             # FOLLOWER 或 OBSERVER
```

```java
public class CheckpointManager {
    private static final int CHECKPOINT_LOG_THRESHOLD = 50_000;

    /**
     * Checkpoint 流程（仅 Leader 执行）：
     *
     * 1. 检查距上次 Checkpoint 以来的 EditLog 条数是否达到阈值
     * 2. 对当前内存元数据加读锁，序列化为 Image 文件
     *    - 使用 Protobuf 序列化（比 Java Serialization 更稳定、版本兼容性好）
     *    - 先写到 image.ckpt，成功后原子重命名为 image.{logId}
     * 3. 通知 Follower/Observer 拉取新 Image（通过 HTTP）
     * 4. 清理过期的 Raft 日志
     *
     * 注意：Checkpoint 期间会临时消耗额外内存（需序列化整个元数据树）
     */
    public void doCheckpoint() { ... }

    /**
     * FE 启动恢复流程：
     *
     * 1. 加载最新的 image.{logId} 文件反序列化到内存
     * 2. 从 Raft 日志中回放 logId 之后的所有 EditLogEntry
     * 3. 恢复完成，元数据达到最新状态
     */
    public void recover() { ... }
}
```

#### 4.2.4 FE 高可用 (Raft 共识)

使用 **JRaft**（或自研 Raft 实现）替代 Doris 的 BDB-JE，提供更透明的共识控制。

| 对比 | BDB-JE (Doris) | JRaft (x-adb) |
|------|-----------------|----------------|
| 协议 | Paxos 变体 | 标准 Raft |
| 可控性 | 黑盒，API 有限 | 开放实现，可定制 |
| 生态 | Berkeley 维护 | 蚂蚁金服开源，社区活跃 |
| Java 适配 | 原生 Java | 原生 Java |
| 成员变更 | 受限 | 标准 Raft Joint Consensus |

```java
public class FERaftService {
    private final RaftNode raftNode;
    private final EditLog editLog;

    // Leader 选举完成后的回调
    public void onLeaderElected(long term) {
        // 1. 更新本节点角色为 Leader
        // 2. 启动 Checkpoint 定时任务
        // 3. 启动 TabletChecker / TabletScheduler
        // 4. 启动 TimestampPrinter (定期写时间戳日志，用于检测 Follower 延迟)
    }

    // 收到 Raft committed log 的回调 (所有节点都会调用)
    public void onLogCommitted(EditLogEntry entry) {
        // Leader: 已经修改过内存，跳过回放
        // Follower/Observer: 回放日志更新内存元数据
        if (!isLeader()) {
            editLog.replayEditLog(entry);
        }
    }
}
```

**FE 启动流程**：

```
首次 Leader 启动:
  1. 初始化空 Catalog
  2. 启动 Raft，自动当选 Leader（单节点）
  3. 等待服务注册

首次 Follower/Observer 启动 (--helper leader_addr):
  1. 通过 HTTP 向 Leader 注册，获取 cluster_id 和 ROLE
  2. 从 Leader 拉取最新 Image
  3. 启动 Raft，作为 Follower 加入集群
  4. 回放 Image 之后的 Raft 日志

后续启动:
  1. 加载本地 Image
  2. 启动 Raft，从其他节点同步日志
  3. 回放 Image 之后的 Raft 日志
  4. 如果被选举为 Leader，执行 onLeaderElected
```

### 4.3 SQL 处理流水线

```
SQL Text
  │
  ▼
┌────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│  Parser    │───▶│  Analyzer    │───▶│  Optimizer   │───▶│  Physical    │
│  (ANTLR4)  │    │  (语义绑定)   │    │  (RBO → CBO) │    │  Planner    │
└────────────┘    └──────────────┘    └──────────────┘    └──────┬───────┘
                                                                 │
                                                          ┌──────▼───────┐
                                                          │  Fragment    │
                                                          │  Planner    │
                                                          └──────┬───────┘
                                                                 │
                                                          ┌──────▼───────┐
                                                          │  Query       │
                                                          │  Scheduler   │
                                                          └──────────────┘
```

#### 4.3.1 Parser

使用 ANTLR4，语法文件覆盖 MySQL 兼容的 DDL/DML/DQL 语法。

#### 4.3.2 Analyzer (语义分析)

```java
public class Analyzer {
    private final Catalog catalog;

    /**
     * 职责：
     * 1. 表名/列名解析：绑定到 Catalog 中的元数据对象
     * 2. 类型推导：推导表达式的返回类型，插入隐式类型转换
     * 3. 合法性验证：分区列约束、聚合函数使用规则等
     * 4. 权限检查
     */
    public AnalyzedStatement analyze(ParsedStatement stmt) throws AnalysisException { ... }
}
```

#### 4.3.3 Optimizer (查询优化器)

**阶段一：RBO（基于规则的优化）**

| 规则 | 说明 |
|------|------|
| 谓词下推 (Predicate Pushdown) | 将 Filter 尽可能下推到 Scan 节点 |
| 列裁剪 (Column Pruning) | 去除查询不需要的列 |
| 分区裁剪 (Partition Pruning) | 根据谓词排除不需要扫描的分区 |
| 分桶裁剪 (Bucket Pruning) | Hash 分桶等值条件下，只扫描匹配的 Tablet |
| 常量折叠 (Constant Folding) | 编译期计算常量表达式 |
| LIMIT 下推 | 将 LIMIT 下推到 Scan 减少数据量 |

**阶段二：CBO（基于代价的优化，渐进实现）**

- 基于统计信息（行数、NDV、min/max）选择 Join 顺序和 Join 算法
- 初期使用简单的基数估计，后续接入采样统计

#### 4.3.4 Physical Planner

将逻辑计划转换为物理执行算子：

| 逻辑节点 | 物理算子 |
|----------|---------|
| LogicalScan | OlapScanOperator |
| LogicalFilter | FilterOperator |
| LogicalProject | ProjectOperator |
| LogicalAgg | HashAggOperator |
| LogicalJoin | HashJoinOperator / BroadcastJoinOperator |
| LogicalSort | SortOperator / TopNOperator |
| LogicalLimit | LimitOperator |

#### 4.3.5 Fragment Planner

将物理计划切分为可在不同 BE 上并行执行的 Fragment：

```java
public class FragmentPlanner {
    /**
     * 切分原则：在 Exchange 边界处切分。
     *
     * Fragment 类型：
     * - SCAN Fragment: 包含 OlapScanOperator，分配到数据所在的 BE
     * - INTERMEDIATE Fragment: 包含 Join/Agg 等算子，接收下游数据
     * - ROOT Fragment: 最终汇聚结果，在 Coordinator FE 或指定 BE 执行
     *
     * Exchange 类型：
     * - SHUFFLE: 按 Hash Key 重分布到所有目标节点
     * - BROADCAST: 将全量数据发送到所有目标节点
     * - GATHER: 将所有节点数据汇聚到一个节点
     * - BUCKET_SHUFFLE: 按分桶规则发送到对应节点 (避免双边 Shuffle)
     */
    public FragmentPlan plan(PhysicalPlan physicalPlan) { ... }
}
```

**Fragment 分发示例**：

```
查询: SELECT a, SUM(b) FROM t WHERE c > 10 GROUP BY a ORDER BY SUM(b) LIMIT 10

Fragment 0 (ROOT, Coordinator 节点):
  TopNOperator(limit=10)
    └── MergeAggOperator(global SUM)
          └── ExchangeReceiver(GATHER)

Fragment 1 (分发到所有 Tablet 所在 BE):
  ExchangeSender(GATHER → Fragment 0)
    └── HashAggOperator(local pre-aggregate)
          └── FilterOperator(c > 10)      ← 也可下推到 Scan
                └── OlapScanOperator(table=t, columns=[a, b, c])

Fragment 1 Instance 分配:
  BE #1: 负责 Tablet [0, 1, 2, 3, 4]
  BE #2: 负责 Tablet [5, 6, 7, 8, 9]
  BE #3: 负责 Tablet [10, 11, 12, 13, 14, 15]
```

#### 4.3.6 Query Scheduler

```java
public class QueryScheduler {
    /**
     * 为每个 SCAN Fragment Instance 选择执行 BE。
     *
     * 调度策略：
     * 1. 数据本地性优先：优先选择 Tablet 的 Replica 所在的 BE
     * 2. 副本选择：在多个 Replica 中选择版本最新且负载最低的
     * 3. 负载均衡：跨 Fragment Instance 均衡分配到不同 BE
     * 4. 容错：如果首选 BE 不可用，选择其他持有副本的 BE
     */
    public Map<Integer, BackendExecParams> schedule(FragmentPlan plan) { ... }
}
```

### 4.4 Tablet 调度系统

负责 Tablet 副本的健康检查、修复和均衡。

#### 4.4.1 TabletChecker

```java
public class TabletChecker implements Runnable {
    private static final int CHECK_INTERVAL_SEC = 20;

    /**
     * 每 20 秒扫描所有 Tablet，评估健康状态：
     *
     * 状态判定（按优先级）：
     * 1. REPLICA_MISSING: 存活副本数 < 期望副本数 → 需要补副本
     * 2. VERSION_INCOMPLETE: 副本数够，但健康副本不足 → 需要补版本
     * 3. REPLICA_UNAVAILABLE: 副本在不可用 BE 上（退役中）→ 需要迁移
     * 4. REDUNDANT: 副本数 > 期望值 → 需要删多余副本
     * 5. HEALTHY: 正常
     *
     * 将问题 Tablet 封装为 TabletSchedCtx 发送给 TabletScheduler。
     */
    @Override
    public void run() { ... }
}
```

#### 4.4.2 TabletScheduler

```java
public class TabletScheduler implements Runnable {
    private static final int SCHEDULE_INTERVAL_SEC = 5;
    private static final int BATCH_SIZE = 50;

    // 优先级队列
    private final PriorityQueue<TabletSchedCtx> pendingTablets;

    // 每个磁盘的并行修复槽位 (默认 2)
    private final int slotNumPerPath = 2;

    /**
     * 每 5 秒调度一批（最多 50 个）Tablet。
     *
     * 修复策略：
     * - REPLICA_MISSING: 选择低负载 BE，从健康副本做完整 Clone
     * - VERSION_INCOMPLETE: 选择数据最完整的副本做增量 Clone
     * - REDUNDANT: 按优先级删除多余副本
     *   删除优先级：退役BE > 损坏 > 断连BE > CLONE中间态 > 版本缺失 > 高负载BE
     *
     * 优先级动态调整（防饥饿）：
     * - 连续 5 次调度失败 → 优先级降低
     * - 30 分钟未被调度 → 优先级提升
     *
     * 修复延迟（避免例行重启期间的无效修复）：
     * - HIGH: 60s
     * - NORMAL: 120s
     * - LOW: 180s
     */
    @Override
    public void run() { ... }
}

public enum TabletSchedPriority {
    VERY_HIGH,   // REDUNDANT（快速释放资源）
    HIGH,        // 多数副本丢失/版本缺失
    NORMAL,      // 少数副本丢失
    LOW          // 跨集群副本缺失
}
```

#### 4.4.3 负载均衡

```java
public class ClusterBalancer {
    /**
     * BE 负载评分 (LoadScore)：
     *
     * loadScore = capacityCoefficient * diskUsageScore
     *           + replicaNumCoefficient * replicaCountScore
     *
     * 两个系数之和 = 1：
     * - 磁盘使用率 < 50%: capacityCoefficient = 0.5
     * - 磁盘使用率 > 75%: capacityCoefficient = 1.0
     * - 50%-75%: 线性插值
     *
     * 均衡策略：
     * 1. 按存储介质（SSD/HDD）分组独立均衡
     * 2. 将 BE 分为 LOW / MID / HIGH 三类
     * 3. 将 Tablet 从 HIGH 节点迁移到 LOW 节点
     * 4. 均衡阈值：BE loadScore 与集群平均值差异 < 10%
     */
    public List<TabletSchedCtx> generateBalanceTasks() { ... }
}
```

### 4.5 事务管理

```java
public class GlobalTransactionManager {
    private final AtomicLong nextTxnId = new AtomicLong(0);

    // 活跃事务
    private final Map<Long, TransactionState> txnIdToState = new ConcurrentHashMap<>();

    // Label 去重 (数据库级别)
    private final Map<Long, Map<String, Long>> dbIdToLabelToTxnId = new ConcurrentHashMap<>();

    /**
     * 事务状态机：
     *
     *   PREPARE  →  COMMITTED  →  VISIBLE
     *      │                        │
     *      └──────► ABORTED ◄───────┘ (异常情况)
     *
     * PREPARE:   数据正在写入 BE，尚未提交
     * COMMITTED: FE 已确认事务提交，EditLog 已持久化
     * VISIBLE:   Publish Version 完成，数据对查询可见
     * ABORTED:   事务回滚
     */

    public long beginTransaction(long dbId, String label) throws DuplicateLabelException { ... }

    /**
     * 提交事务：
     * 1. 检查所有参与 Tablet 的 Quorum 副本写入成功
     * 2. 将事务状态变更写入 EditLog（OP_COMMIT_TXN）
     * 3. 触发 Publish Version
     */
    public void commitTransaction(long txnId, List<TabletCommitInfo> commitInfos) { ... }

    /**
     * Publish Version：
     * 1. 向所有相关 BE 发送 PublishVersion RPC
     * 2. BE 将新 Rowset 标记为可见（加入版本链）
     * 3. 全部 BE 确认后，事务状态变为 VISIBLE
     */
    public void publishVersion(long txnId) { ... }
}
```

---

## 五、BE 详细设计

### 5.1 BE 内部架构

```
┌──────────────────────────────────────────────────────────────────┐
│                          BE Node                                 │
│                                                                  │
│  ┌───────────────────────────────────────────────────────────┐   │
│  │                  gRPC Service Layer                        │   │
│  │  FragmentExecution · DataIngestion · TabletAdmin · Health  │   │
│  └──────────────────────────┬────────────────────────────────┘   │
│                             │                                    │
│  ┌──────────────────────────▼────────────────────────────────┐   │
│  │                  Execution Engine                          │   │
│  │                                                            │   │
│  │  ┌────────────────────────────────────────────────────┐    │   │
│  │  │              Pipeline Engine                        │    │   │
│  │  │  ┌──────────┐ ┌──────────┐ ┌──────────┐           │    │   │
│  │  │  │Pipeline 1│ │Pipeline 2│ │Pipeline N│           │    │   │
│  │  │  │ Source→  │ │ Source→  │ │ Source→  │           │    │   │
│  │  │  │ Op→Sink │ │ Op→Sink │ │ Op→Sink │           │    │   │
│  │  │  └──────────┘ └──────────┘ └──────────┘           │    │   │
│  │  │                                                     │    │   │
│  │  │  ┌──────────────────────────────────────────────┐   │    │   │
│  │  │  │ Thread Pool (固定大小 = CPU 核数)             │   │    │   │
│  │  │  │ 多级反馈队列调度 + Work Stealing              │   │    │   │
│  │  │  └──────────────────────────────────────────────┘   │    │   │
│  │  └────────────────────────────────────────────────────┘    │   │
│  │                                                            │   │
│  │  ┌────────────────────────────────────────────────────┐    │   │
│  │  │          Vectorized Operators                       │    │   │
│  │  │  Scan · Filter · Project · HashAgg · HashJoin ·     │    │   │
│  │  │  Sort · TopN · Exchange · Union                     │    │   │
│  │  └────────────────────────────────────────────────────┘    │   │
│  └────────────────────────────────────────────────────────────┘   │
│                             │                                    │
│  ┌──────────────────────────▼────────────────────────────────┐   │
│  │                  Storage Engine                            │   │
│  │                                                            │   │
│  │  ┌──────────────────┐  ┌──────────────────────────────┐   │   │
│  │  │  Tablet Manager  │  │    Ingestion Engine          │   │   │
│  │  │                  │  │  ┌─────────┐  ┌───────────┐  │   │   │
│  │  │  Tablet Registry │  │  │MemTable │  │ Parquet   │  │   │   │
│  │  │  Version Manager │  │  │ (Write  │→ │ Writer    │  │   │   │
│  │  │  Compaction Mgr  │  │  │  Buffer)│  │           │  │   │   │
│  │  └──────────────────┘  │  └─────────┘  └───────────┘  │   │   │
│  │                        └──────────────────────────────┘   │   │
│  │                                                            │   │
│  │  ┌────────────────────────────────────────────────────┐   │   │
│  │  │              Parquet Access Layer                    │   │   │
│  │  │  ParquetReader · ParquetWriter                      │   │   │
│  │  │  Predicate Pushdown · Column Pruning                │   │   │
│  │  │  BloomFilter · PageIndex · Statistics                │   │   │
│  │  └────────────────────────────────────────────────────┘   │   │
│  └────────────────────────────────────────────────────────────┘   │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐   │
│  │                  Local Disk                                │   │
│  │  storage_root/                                             │   │
│  │    ├── tablet_{id}/                                        │   │
│  │    │     ├── rowset_{version}.parquet                      │   │
│  │    │     ├── rowset_{version}.parquet                      │   │
│  │    │     └── tablet_meta.json                              │   │
│  │    ├── tablet_{id}/                                        │   │
│  │    └── ...                                                 │   │
│  └────────────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────┘
```

### 5.2 存储引擎

#### 5.2.1 存储层次

```
Tablet (数据管理最小单元)
  └── Rowset (一次导入或一次 Compaction 的产出)
        ├── version: [startVersion, endVersion]
        ├── state: COMMITTED / VISIBLE
        └── Parquet File (物理文件)
              ├── Row Group 0 (目标 256MB)
              │     ├── Column Chunk: sort_key_col_0
              │     ├── Column Chunk: sort_key_col_1
              │     ├── Column Chunk: value_col_0
              │     └── ...
              ├── Row Group 1
              ├── Bloom Filters
              ├── Column Index + Offset Index
              └── Footer (Schema + Statistics + Metadata)
```

#### 5.2.2 Tablet 目录结构

```
storage_root/
  ├── data/
  │     ├── tablet_10001/
  │     │     ├── rowset_v2_v2.parquet        # 版本 [2,2] 的数据
  │     │     ├── rowset_v3_v3.parquet        # 版本 [3,3] 的数据
  │     │     ├── rowset_v4_v5.parquet        # Compaction 合并后 [4,5]
  │     │     └── tablet_meta.pb              # Tablet 元数据 (Protobuf)
  │     ├── tablet_10002/
  │     └── ...
  └── trash/                                   # 被删除的 Rowset 暂存 (可恢复)
```

#### 5.2.3 Tablet 元数据 (BE 本地)

```java
/**
 * Tablet 在 BE 本地的元数据。
 * 持久化到 tablet_meta.pb (Protobuf 格式)。
 * 也可选用 RocksDB 作为 KV 存储 (参考 Doris)。
 */
public class TabletMeta {
    private long tabletId;
    private long tableId;
    private long partitionId;
    private int schemaHash;
    private KeysType keysType;
    private TableSchema schema;
    private List<String> sortKeys;

    // Rowset 版本链
    private final TreeMap<Long, Rowset> versionToRowset = new TreeMap<>();

    /**
     * 获取对查询可见的 Rowset 列表。
     * 只返回 state = VISIBLE 且版本链连续的 Rowset。
     */
    public List<Rowset> getVisibleRowsets(long queryVersion) { ... }

    /**
     * 添加新的 Rowset（导入完成后）。
     * 初始状态为 COMMITTED，等 FE Publish Version 后变为 VISIBLE。
     */
    public void addRowset(Rowset rowset) { ... }
}

public class Rowset {
    private final String rowsetId;        // 全局唯一 ID
    private final long startVersion;
    private final long endVersion;
    private final String parquetFilePath; // 对应的 Parquet 文件路径
    private final long fileSize;
    private final long rowCount;
    private final long createTime;
    private RowsetState state;            // COMMITTED → VISIBLE
}
```

#### 5.2.4 Parquet 文件格式详细规格

x-adb 使用标准 Apache Parquet 格式，附加自定义的 Key-Value Metadata：

```
┌──────────────────────────────────────┐
│ Magic: "PAR1" (4 bytes)              │
├──────────────────────────────────────┤
│ Row Group 0 (目标: 256MB)            │
│   Column Chunk: col_0               │
│     Dictionary Page (如果启用)       │
│     Data Page 0 (64KB)               │
│     Data Page 1                      │
│     ...                              │
│   Column Chunk: col_1               │
│     ...                              │
│   ...                                │
├──────────────────────────────────────┤
│ Row Group 1 ...                      │
├──────────────────────────────────────┤
│ Bloom Filters (每个 Column Chunk)    │
│   使用 Split Block Bloom Filter      │
│   哈希: XXH64, 误判率: 1%            │
├──────────────────────────────────────┤
│ Column Index (每 Page 的 min/max)    │
│ Offset Index (行→Page 映射)          │
├──────────────────────────────────────┤
│ File Footer (Thrift TCompactProtocol)│
│   Schema                             │
│   Row Group Metadata                 │
│     Column Chunk Metadata            │
│       statistics: min, max,          │
│         null_count, distinct_count   │
│       bloom_filter_offset/length     │
│   Key-Value Metadata                 │
│     "x-adb.tablet.id" = "10001"      │
│     "x-adb.rowset.id" = "rs_xxx"     │
│     "x-adb.version" = "[3,3]"        │
│     "x-adb.sort.keys" = "user_id,ts" │
│     "x-adb.keys.type" = "DUPLICATE"  │
│     "x-adb.schema.hash" = "12345"    │
├──────────────────────────────────────┤
│ Footer Length (4 bytes, little-endian)│
│ Magic: "PAR1" (4 bytes)              │
└──────────────────────────────────────┘
```

**Parquet 配置**：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| Row Group Size | 256MB | 平衡 IO 效率和内存占用 |
| Page Size | 64KB | 平衡谓词下推粒度和开销 |
| Compression | ZSTD (level 3) | 压缩比和速度的最佳平衡 |
| Dictionary Encoding | 自动（低基数列启用） | 字典大小超 1MB 时回退 PLAIN |
| Bloom Filter | sort key 列 + 用户指定列 | 1% 误判率 |
| Page Index | 始终启用 | ColumnIndex + OffsetIndex |
| Statistics | 所有列 | min/max/null_count |

**编码选择**：

| 数据类型 | 编码 | 理由 |
|---------|------|------|
| 低基数 VARCHAR | Dictionary + RLE | 极大压缩比 |
| 高基数 VARCHAR | DELTA_BYTE_ARRAY | 利用公共前缀 |
| BIGINT/INT (时间戳/自增) | DELTA_BINARY_PACKED | 利用单调性 |
| FLOAT/DOUBLE | BYTE_STREAM_SPLIT + ZSTD | 显著提高浮点数压缩比 |
| BOOLEAN | RLE | 天然适合 |

#### 5.2.5 ParquetReader (查询读取)

```java
public class ParquetTabletReader implements AutoCloseable {
    private final TabletMeta tabletMeta;
    private final List<Rowset> visibleRowsets;

    /**
     * 扫描一个 Tablet 的数据。
     *
     * 多级过滤流程：
     * 1. Rowset 过滤：根据 Rowset 的版本范围确定需要读取的文件
     * 2. Row Group 过滤：读取 Parquet Footer，基于 min/max 统计跳过不匹配的 Row Group
     * 3. Bloom Filter 过滤：对等值条件检查 Bloom Filter，跳过不包含目标值的 Column Chunk
     * 4. Page 过滤：基于 ColumnIndex (每 Page 的 min/max) 跳过不匹配的 Page
     * 5. Column Pruning：只读取查询需要的列的 Column Chunk
     * 6. 解压 + 解码：ZSTD 解压 → 编码解码 → 物化为 ColumnBatch
     *
     * 对于 UNIQUE KEY / AGGREGATE KEY 表：
     * - 如果多个 Rowset 包含相同 Key 的数据，需要在读取时做归并
     * - UNIQUE KEY: 保留最新版本的行
     * - AGGREGATE KEY: 按聚合函数合并
     *
     * @param requiredColumns 需要读取的列
     * @param predicate      谓词条件（下推到 Parquet 层）
     * @param queryVersion   查询版本（MVCC）
     */
    public CloseableIterator<ColumnBatch> scan(
            List<String> requiredColumns,
            Expression predicate,
            long queryVersion) {
        // ...
    }
}
```

#### 5.2.6 ParquetWriter (导入写入)

```java
public class ParquetTabletWriter implements AutoCloseable {
    private final TabletMeta tabletMeta;
    private final ParquetWriteConfig config;

    /**
     * 将数据写入一个新的 Parquet 文件（对应一个新 Rowset）。
     *
     * 流程：
     * 1. 接收 ColumnBatch 数据
     * 2. 按 sort key 排序
     * 3. 编码为列式格式（自动选择编码方案）
     * 4. 生成统计信息（min/max、Bloom Filter、Page Index）
     * 5. ZSTD 压缩
     * 6. 写入本地磁盘
     *
     * 使用 parquet-java (parquet-hadoop) 库实现。
     */
    public RowsetWriteResult write(Iterator<ColumnBatch> data) { ... }
}
```

### 5.3 数据导入流程

#### 5.3.1 INSERT 完整路径

```
Client: INSERT INTO table VALUES (...)
  │
  ▼
FE: Coordinator
  │
  ├── 1. 解析 INSERT 语句
  ├── 2. BeginTransaction(dbId, label) → 分配 txnId
  ├── 3. 按 Partition 分区键路由每行数据到目标 Partition
  ├── 4. 在 Partition 内按 hash(dist_key) % buckets 路由到目标 Tablet
  ├── 5. 将数据按 (Tablet, 副本所在 BE) 分组
  ├── 6. 通过 gRPC 流式发送数据到每个 BE（所有副本同步写入）
  │
  ▼
BE: 接收写入数据（每个副本独立执行）
  │
  ├── 7. 数据写入 MemTable (内存缓冲区，默认 256MB)
  ├── 8. MemTable 满或导入结束时 Flush:
  │     a. 按 sort key 排序
  │     b. 编码 + 压缩为 Parquet 文件
  │     c. 生成统计信息和索引
  │     d. 写入本地磁盘 → 生成新 Rowset (state=COMMITTED)
  ├── 9. 向 FE 汇报写入完成 (TabletCommitInfo)
  │
  ▼
FE: 提交事务
  │
  ├── 10. 检查 Quorum 副本写入成功（3 副本中 2 个成功）
  ├── 11. CommitTransaction → 写 EditLog (OP_COMMIT_TXN)
  ├── 12. PublishVersion: 向所有相关 BE 发送 RPC
  │       BE 收到后将 Rowset state 从 COMMITTED 改为 VISIBLE
  └── 13. 事务状态变为 VISIBLE，数据对查询可见
```

#### 5.3.2 MemTable

```java
public class MemTable {
    private final long tabletId;
    private final TableSchema schema;
    private final List<String> sortKeys;
    private final KeysType keysType;

    // 数据缓冲
    private final List<ColumnBatch> bufferedBatches = new ArrayList<>();
    private long currentBytes = 0;

    // 阈值配置
    private static final long FLUSH_THRESHOLD_BYTES = 256 * 1024 * 1024; // 256MB

    public void insert(ColumnBatch batch) {
        bufferedBatches.add(batch);
        currentBytes += batch.estimateBytes();
        if (currentBytes >= FLUSH_THRESHOLD_BYTES) {
            flush();
        }
    }

    /**
     * Flush 流程：
     * 1. 合并所有 bufferedBatches
     * 2. 按 sort key 全局排序
     * 3. AGGREGATE KEY 表：在排序后对相邻的相同 Key 行做预聚合
     * 4. UNIQUE KEY 表：在排序后对相邻的相同 Key 行保留最新行
     * 5. 通过 ParquetTabletWriter 写入磁盘 → 生成 Rowset
     * 6. 清空 buffer
     */
    public FlushResult flush() { ... }
}
```

### 5.4 Compaction

#### 5.4.1 设计目标

每次导入产生一个新 Rowset（一个 Parquet 文件）。随着导入次数增加：
- 文件数量增长 → 查询时需要读取和归并大量文件 → 性能下降
- 小文件过多 → 文件系统元数据开销

Compaction 通过合并小文件为大文件来解决这些问题。

#### 5.4.2 两级 Compaction

```java
public class CompactionManager {
    /**
     * Cumulative Compaction (增量合并)：
     * - 合并近期导入的小 Rowset
     * - 触发条件：增量 Rowset 数量 >= 5
     * - 每次最多合并 1000 个 Rowset
     * - 合并过程：
     *   1. 选择连续版本的 Rowset 集合 [v3,v3], [v4,v4], [v5,v5]
     *   2. 归并读取所有 Rowset（按 sort key 归并排序）
     *   3. AGGREGATE KEY 表在归并时执行聚合
     *   4. UNIQUE KEY 表在归并时执行去重（保留最新版本）
     *   5. 写入新 Rowset [v3,v5]
     *   6. 删除原始 Rowset
     *
     * 晋级机制：
     * - 当 Cumulative Compaction 产出的 Rowset > 1GB 时，晋级为 Base 级别
     */
    public void doCumulativeCompaction(long tabletId) { ... }

    /**
     * Base Compaction (基础合并)：
     * - 将 Cumulative 层的大 Rowset 与 Base Rowset (最底层) 合并
     * - 触发条件：Cumulative 层 Rowset 数量 >= 5 且
     *   总大小 > Base Rowset 大小 * 30%
     * - 每 9 轮 Cumulative Compaction 执行 1 轮 Base Compaction
     */
    public void doBaseCompaction(long tabletId) { ... }
}
```

**Compaction 对 Parquet 文件的特殊处理**：

与 Doris 自研格式不同，Parquet 文件一旦写入就是不可变的。Compaction 流程：

```
输入: rowset_v3_v3.parquet + rowset_v4_v4.parquet + rowset_v5_v5.parquet
  │
  ├── 分别打开 ParquetReader
  ├── 按 sort key 归并排序（多路归并）
  ├── 写入新的 ParquetWriter → rowset_v3_v5.parquet
  │     (重新生成 Row Group、统计信息、索引)
  └── 原始文件移入 trash/ (延迟删除，支持恢复)
```

#### 5.4.3 Compaction 调度

```java
public class CompactionScheduler {
    // 每个磁盘的 Compaction 并发数
    private static final int HDD_CONCURRENT = 4;
    private static final int SSD_CONCURRENT = 8;

    /**
     * Compaction 评分 (Score)：
     * - 基于 Tablet 当前的 Rowset 数量和大小计算
     * - Score 越高越优先被调度
     * - 全局 Score 许可上限 10000，防止过度 Compaction
     *
     * 调度顺序：
     * 1. 选择 Score 最高的 Tablet
     * 2. 检查该 Tablet 所在磁盘是否有空闲 Compaction 槽位
     * 3. 有空闲则执行，否则等待
     */
    public void schedule() { ... }
}
```

### 5.5 向量化执行引擎

#### 5.5.1 数据结构

```java
/**
 * ColumnBatch: 向量化执行引擎的基本数据单元。
 * 类似 Arrow RecordBatch，每次处理一批数据（默认 4096 行）。
 */
public class ColumnBatch {
    public static final int DEFAULT_BATCH_SIZE = 4096;

    private final int rowCount;
    private final ColumnVector[] columns;
    private final TableSchema schema;

    public ColumnVector getColumn(int index) { return columns[index]; }
    public int getRowCount() { return rowCount; }
    public long estimateBytes() { ... }
}

/**
 * ColumnVector: 一列数据的内存表示。
 * 连续内存布局，对 CPU cache 友好。
 */
public abstract class ColumnVector implements AutoCloseable {
    protected final DataType dataType;
    protected final int capacity;
    protected final boolean[] nullFlags;  // null 位图
    protected int size;                    // 当前行数

    public abstract boolean isNull(int rowIndex);
    public abstract void appendNull();
}

public class IntVector extends ColumnVector {
    private final int[] values;
    public int getInt(int rowIndex) { return values[rowIndex]; }
    public void appendInt(int value) { values[size++] = value; }
}

public class LongVector extends ColumnVector {
    private final long[] values;
    public long getLong(int rowIndex) { return values[rowIndex]; }
}

public class DoubleVector extends ColumnVector {
    private final double[] values;
    public double getDouble(int rowIndex) { return values[rowIndex]; }
}

/**
 * 变长字符串列。连续存储减少内存碎片。
 */
public class VarcharVector extends ColumnVector {
    private byte[] data;       // 所有字符串连续存储
    private int[] offsets;     // 每个字符串起始偏移
    private int[] lengths;     // 每个字符串长度
    private int dataOffset;    // 当前写入位置

    public String getString(int rowIndex) {
        return new String(data, offsets[rowIndex], lengths[rowIndex], StandardCharsets.UTF_8);
    }

    public byte[] getBytes(int rowIndex) {
        return Arrays.copyOfRange(data, offsets[rowIndex], offsets[rowIndex] + lengths[rowIndex]);
    }
}
```

#### 5.5.2 Pipeline 执行引擎

参考 Doris Pipeline 引擎，将查询计划在阻塞边界处切分为多个 Pipeline，由固定线程池调度执行：

```java
/**
 * Pipeline: 一条线性的算子链。
 * 头部是 SourceOperator（只产出数据），尾部是 SinkOperator（只消费数据），
 * 中间是流式非阻塞算子。
 *
 * 切分原则：在阻塞算子处切分。
 * 原始 HashJoinNode → JoinBuildSink + JoinProbeSource (两个 Pipeline)
 * 原始 HashAggNode  → AggSink + AggSource (两个 Pipeline)
 * 原始 SortNode     → SortSink + SortSource (两个 Pipeline)
 */
public class Pipeline {
    private final int pipelineId;
    private final SourceOperator source;
    private final List<Operator> operators;   // 中间算子
    private final SinkOperator sink;
    private final List<Pipeline> dependencies; // 前置 Pipeline（必须先完成）
}

/**
 * PipelineTask: Pipeline 的一个并行执行实例。
 *
 * 状态机：
 *   NOT_READY → BLOCKED → RUNNABLE → PENDING_FINISH → FINISHED
 *                  │                        │
 *                  └────────────────────────┘ (重新变 RUNNABLE)
 *
 * 可调度条件：
 * 1. 所有 dependencies 已完成
 * 2. Source 有数据可读
 * 3. Sink 可以接收数据
 */
public class PipelineTask {
    private final Pipeline pipeline;
    private final int instanceId;
    private volatile PipelineTaskState state;
    private long cpuTimeNanos;          // 累计 CPU 时间
    private int processedBatches;       // 已处理批次数

    /**
     * 执行一个时间片：
     * 1. 从 Source 拉取一个 ColumnBatch
     * 2. 依次通过中间算子处理
     * 3. 推送到 Sink
     * 4. 如果超过时间片或无数据可读，让出执行权
     */
    public ExecutionResult execute() { ... }
}

/**
 * PipelineExecutor: 固定大小的执行线程池。
 * 线程数 = CPU 核数。
 */
public class PipelineExecutor {
    private final int threadCount;
    private final PipelineTaskQueue[] taskQueues; // 每个线程一个队列

    /**
     * 多级反馈队列调度 (MLFQ)：
     * - Level 1: 新任务，时间片最短，优先级最高 (50% 时间)
     * - Level 2: 降级任务 (25% 时间)
     * - Level 3: 长时间运行任务 (12.5% 时间)
     * - ...
     *
     * 每个 Query 在每级有 CPU 时间配额，耗尽后降级到下一级。
     * 保证小查询快速完成，大查询不会饿死。
     */
    public void submit(PipelineTask task) { ... }

    /**
     * Work Stealing: 当本线程队列为空时，从其他线程队列偷取任务。
     */
    private PipelineTask steal() { ... }
}
```

#### 5.5.3 核心 Operator

```java
// ========== Source Operators ==========

/**
 * 从 Parquet 文件扫描数据。
 * 异步 IO，不阻塞 Pipeline 线程。
 */
public class OlapScanOperator implements SourceOperator {
    private final List<TabletScanRange> scanRanges; // 要扫描的 Tablet 及版本
    private final List<String> requiredColumns;
    private final Expression predicate;
    private final Queue<ColumnBatch> prefetchedBatches; // 预取队列

    @Override
    public boolean hasNext() { ... }

    @Override
    public ColumnBatch getNext() {
        // 1. 从预取队列获取数据
        // 2. 如果队列为空，触发异步预取
        // 3. Parquet 多级过滤（Row Group → Bloom Filter → Page → Data）
    }
}

/**
 * 从其他 BE 接收 Exchange 数据。
 */
public class ExchangeSourceOperator implements SourceOperator {
    private final BlockingQueue<ColumnBatch> receiveQueue;
    // ...
}

// ========== 中间 Operators ==========

/**
 * 过滤算子：对 ColumnBatch 中每行评估谓词。
 * 向量化执行：一次评估整列，生成 selection 位图。
 */
public class FilterOperator implements Operator {
    private final Expression predicate;

    @Override
    public ColumnBatch process(ColumnBatch input) {
        boolean[] selected = predicate.evaluateBatch(input);
        return input.filter(selected);
    }
}

/**
 * 列裁剪/投影算子。
 */
public class ProjectOperator implements Operator {
    private final List<Expression> projections;

    @Override
    public ColumnBatch process(ColumnBatch input) {
        // 计算投影表达式，输出新的 ColumnBatch
    }
}

// ========== 阻塞 Operators (拆分为 Sink + Source) ==========

/**
 * Hash 聚合的 Sink 端：构建 Hash Table。
 */
public class HashAggSinkOperator implements SinkOperator {
    private final List<Expression> groupByExprs;
    private final List<AggregateFunction> aggFunctions;
    private final HashMap<GroupKey, AggregateState[]> hashTable;

    @Override
    public void consume(ColumnBatch input) {
        // 对 input 中每行：
        // 1. 计算 group key
        // 2. 在 hash table 中查找或创建 entry
        // 3. 更新 AggregateState
    }
}

/**
 * Hash 聚合的 Source 端：输出聚合结果。
 * 在 Sink 处理完所有输入后才可执行。
 */
public class HashAggSourceOperator implements SourceOperator {
    private final HashMap<GroupKey, AggregateState[]> hashTable; // 共享引用
    private Iterator<Map.Entry<GroupKey, AggregateState[]>> iterator;

    @Override
    public ColumnBatch getNext() {
        // 从 hash table 中取出一批 entry，转换为 ColumnBatch
    }
}

/**
 * Hash Join Build Sink: 消费 Build 侧数据，构建 Hash Table。
 */
public class HashJoinBuildSinkOperator implements SinkOperator {
    private final Expression joinKey;
    private final JoinHashTable hashTable;

    @Override
    public void consume(ColumnBatch input) {
        // 对 input 中每行计算 join key，插入 hash table
    }
}

/**
 * Hash Join Probe Source: 消费 Probe 侧数据，探测 Hash Table 输出结果。
 */
public class HashJoinProbeSourceOperator implements SourceOperator {
    private final Operator probeInput;
    private final Expression joinKey;
    private final JoinHashTable hashTable; // 共享引用，Build 完成后可用
    private final JoinType joinType;

    @Override
    public ColumnBatch getNext() {
        // 1. 从 probeInput 获取一个 ColumnBatch
        // 2. 对每行计算 join key，探测 hash table
        // 3. 输出匹配的行对
    }
}

/**
 * Sort Sink: 接收所有输入并排序。
 */
public class SortSinkOperator implements SinkOperator {
    private final List<SortSpec> sortSpecs;
    private final List<ColumnBatch> buffered = new ArrayList<>();

    @Override
    public void consume(ColumnBatch input) {
        buffered.add(input);
    }

    @Override
    public void finalize() {
        // 全量排序
    }
}

/**
 * Sort Source: 输出排序后的数据。
 */
public class SortSourceOperator implements SourceOperator {
    // 输出已排序的 ColumnBatch 流
}

/**
 * TopN: 优化的 Sort + Limit。
 * 使用优先队列，内存占用 = O(N)。
 */
public class TopNSinkOperator implements SinkOperator {
    private final List<SortSpec> sortSpecs;
    private final int limit;
    private final PriorityQueue<Row> heap;

    @Override
    public void consume(ColumnBatch input) {
        // 对每行与堆顶比较，维护 Top N
    }
}

// ========== Exchange (跨 BE 数据传输) ==========

/**
 * Exchange Sink: 将数据按策略发送到目标 BE。
 */
public class ExchangeSinkOperator implements SinkOperator {
    private final ExchangeType exchangeType; // SHUFFLE, BROADCAST, GATHER, BUCKET_SHUFFLE
    private final List<GrpcChannel> targetChannels;
    private final Expression partitionExpr; // SHUFFLE 时的分区表达式

    @Override
    public void consume(ColumnBatch input) {
        switch (exchangeType) {
            case SHUFFLE:
                // 按 hash(partitionExpr) % targetCount 分发每行到对应目标
                break;
            case BROADCAST:
                // 将整个 batch 发送到所有目标
                break;
            case GATHER:
                // 发送到单一目标 (Coordinator)
                break;
            case BUCKET_SHUFFLE:
                // 按分桶规则发送到对应 BE
                break;
        }
    }
}
```

### 5.6 副本写入与管理

#### 5.6.1 写入副本同步

Shared-Nothing 架构下，写入时所有副本同步接收数据：

```
FE 发送 IngestData RPC
  │
  ├──── gRPC ────► BE #1 (Replica 1): 写入 MemTable → Flush → Rowset
  ├──── gRPC ────► BE #2 (Replica 2): 写入 MemTable → Flush → Rowset
  └──── gRPC ────► BE #3 (Replica 3): 写入 MemTable → Flush → Rowset
  │
  ▼
FE 等待 Quorum (2/3) 成功 → CommitTransaction
```

#### 5.6.2 Clone 修复

```java
public class CloneTask {
    /**
     * Clone 流程（FE 生成，目标 BE 执行）：
     *
     * 1. 目标 BE 向源 BE 请求 Tablet Snapshot
     * 2. 源 BE 生成一致性快照:
     *    - 完整 Clone: 拷贝所有 VISIBLE 的 Rowset (Parquet 文件)
     *    - 增量 Clone: 只拷贝目标缺失的版本对应的 Rowset
     * 3. 目标 BE 通过 gRPC 流式下载 Parquet 文件
     * 4. 目标 BE 加载文件，注册 Rowset
     * 5. 向 FE 汇报 Clone 完成
     *
     * 超时计算: max(3min, tabletSize / 5MB/s), 上限 2h
     */
    public void execute() { ... }
}
```

### 5.7 心跳与状态汇报

```java
public class BeHeartbeatService {
    private static final int HEARTBEAT_INTERVAL_SEC = 10;

    /**
     * 每 10 秒向 FE 发送心跳：
     *
     * 汇报内容：
     * - BE 存活状态
     * - CPU / 内存 / 磁盘使用率
     * - 各 Tablet 的版本信息 (version, rowCount, dataSize)
     * - 正在执行的 Fragment 数量
     * - Compaction 状态
     *
     * FE 侧：
     * - 超过 2 个心跳周期未收到 → 标记 BE 不可用
     * - 根据心跳信息更新 BE 状态 → 触发 TabletChecker 检查
     */
    public HeartbeatResponse heartbeat(HeartbeatRequest request) { ... }
}
```

---

## 六、gRPC 通信协议

### 6.1 服务定义

```protobuf
syntax = "proto3";
package xadb.protocol;

// ===== BE 注册与心跳 =====
service BackendService {
    rpc Register(RegisterRequest) returns (RegisterResponse);
    rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);
}

message HeartbeatRequest {
    int64 backend_id = 1;
    double cpu_usage_percent = 2;
    double memory_usage_percent = 3;
    repeated DiskInfo disk_infos = 4;
    repeated TabletReportInfo tablet_reports = 5;
    int32 running_fragments = 6;
    int32 running_compactions = 7;
}

message TabletReportInfo {
    int64 tablet_id = 1;
    int64 version = 2;
    int64 data_size = 3;
    int64 row_count = 4;
    ReplicaState state = 5;
}

// ===== 查询执行 =====
service QueryService {
    rpc ExecuteFragment(FragmentRequest) returns (stream FragmentResultBatch);
    rpc CancelFragment(CancelRequest) returns (CancelResponse);
}

message FragmentRequest {
    string query_id = 1;
    int32 fragment_id = 2;
    int32 instance_id = 3;
    bytes serialized_plan = 4;           // 序列化的 Pipeline 计划
    repeated TabletScanRange scan_ranges = 5;
    QueryOptions query_options = 6;      // 超时、内存限制等
}

message TabletScanRange {
    int64 tablet_id = 1;
    int64 version = 2;                   // 查询版本
    repeated string parquet_files = 3;   // Rowset 对应的文件列表
}

message FragmentResultBatch {
    string query_id = 1;
    bytes column_batch_data = 2;         // 序列化的 ColumnBatch
    bool eos = 3;                         // End of Stream
    QueryStats stats = 4;
}

// ===== 数据导入 =====
service IngestionService {
    rpc IngestTablet(stream IngestRequest) returns (IngestResponse);
    rpc PublishVersion(PublishVersionRequest) returns (PublishVersionResponse);
}

message IngestRequest {
    int64 txn_id = 1;
    int64 tablet_id = 2;
    bytes column_batch_data = 3;         // 要写入的数据
}

message IngestResponse {
    bool success = 1;
    int64 tablet_id = 2;
    int64 version = 3;
    string rowset_id = 4;
    string parquet_file_path = 5;
    int64 row_count = 6;
    int64 file_size = 7;
}

message PublishVersionRequest {
    int64 txn_id = 1;
    repeated TabletVersionPair tablet_versions = 2;
}

message TabletVersionPair {
    int64 tablet_id = 1;
    int64 version = 2;
}

// ===== Tablet 管理 =====
service TabletService {
    rpc CreateTablet(CreateTabletRequest) returns (CreateTabletResponse);
    rpc DropTablet(DropTabletRequest) returns (DropTabletResponse);
    rpc CloneTablet(CloneTabletRequest) returns (CloneTabletResponse);
    rpc Snapshot(SnapshotRequest) returns (stream SnapshotData);
    rpc CompactTablet(CompactRequest) returns (CompactResponse);
}

// ===== BE 间数据交换 =====
service ExchangeService {
    rpc TransmitData(stream DataPacket) returns (TransmitResponse);
}

message DataPacket {
    string query_id = 1;
    int32 sender_id = 2;
    int32 receiver_id = 3;
    bytes column_batch_data = 4;
    bool eos = 5;
}
```

---

## 七、查询执行端到端示例

```sql
SELECT category_id, COUNT(*) AS cnt
FROM user_behavior
WHERE dt = '2024-01-01' AND user_id > 1000
GROUP BY category_id
ORDER BY cnt DESC
LIMIT 10;
```

**执行流程**：

```
1. Parser: SQL → AST

2. Analyzer:
   - 解析 user_behavior → 绑定到 Table(id=1001)
   - 解析列名 → 绑定到 ColumnMetadata
   - dt = '2024-01-01' → 分区条件
   - user_id > 1000 → 过滤条件

3. Optimizer (RBO):
   - 分区裁剪: dt = '2024-01-01' → 只扫描 Partition p20240101
   - 列裁剪: 只需 category_id, user_id (dt 在分区裁剪后不需要读)
   - 谓词下推: user_id > 1000 下推到 Scan

4. Physical Plan:
   TopN(limit=10, sort=cnt DESC)
     └── GlobalAgg(group=category_id, agg=COUNT→SUM)
           └── Exchange(GATHER)
                 └── LocalAgg(group=category_id, agg=COUNT)
                       └── Scan(table=user_behavior,
                               partition=p20240101,
                               columns=[category_id, user_id],
                               predicate=user_id > 1000)

5. Fragment Plan:
   Fragment 0 (ROOT):
     TopNSink
       └── AggSource(global merge)
             └── AggSink(merge partial)
                   └── ExchangeSource(GATHER)

   Fragment 1 (SCAN, 分发到 BE):
     ExchangeSink(GATHER)
       └── AggSource(local output)
             └── AggSink(local aggregate)
                   └── ScanSource(parquet scan)

6. Scheduler:
   p20240101 有 16 个 Tablet
   3 个 BE 节点
   分配 (基于副本位置):
     BE#1: Tablet [0-5] → Fragment 1 Instance 0
     BE#2: Tablet [6-10] → Fragment 1 Instance 1
     BE#3: Tablet [11-15] → Fragment 1 Instance 2

7. BE 执行 (以 BE#1 为例):
   Pipeline 1: ScanSource → AggSink
     ScanSource:
       对每个 Tablet 的每个可见 Rowset 的 Parquet 文件:
         a. 读取 Footer → Row Group 元数据
         b. 检查 user_id 列 min/max → 跳过 max ≤ 1000 的 Row Group
         c. 只读取 category_id 和 user_id 两个 Column Chunk
         d. 在 Page 级别进一步过滤 (ColumnIndex)
         e. 输出 ColumnBatch[category_id, user_id]
     AggSink:
       对每个 ColumnBatch:
         a. 过滤 user_id ≤ 1000 的行
         b. 对 category_id 计算 hash → 查找/插入 hash table
         c. 对应 count +1

   Pipeline 2 (Pipeline 1 完成后): AggSource → ExchangeSink
     AggSource: 遍历 hash table，输出 ColumnBatch[category_id, count]
     ExchangeSink: 发送到 FE

8. FE 执行 Fragment 0:
   ExchangeSource: 接收 3 个 BE 的局部聚合结果
   AggSink: 合并相同 category_id 的 count (SUM)
   AggSource: 输出全局聚合结果
   TopNSink: 取 count 最大的 10 条
   返回给客户端
```

---

## 八、Maven 模块结构

```
x-adb/
├── pom.xml                              (Parent POM)
│
├── x-adb-common/                        (公共类型与工具)
│   └── src/main/java/.../common/
│       ├── type/                        DataType, ColumnVector, ColumnBatch
│       ├── expression/                  Expression, Predicate, AggregateFunction
│       ├── schema/                      TableSchema, ColumnMetadata
│       └── exception/                   异常定义
│
├── x-adb-protocol/                      (gRPC 通信协议)
│   └── src/main/proto/                  .proto 文件
│
├── x-adb-fe/                            (Frontend)
│   └── src/main/java/.../fe/
│       ├── server/                      FE 启动入口, MySQL Protocol Server
│       ├── parser/                      ANTLR4 SQL 解析器
│       ├── analyzer/                    语义分析
│       ├── optimizer/                   查询优化 (RBO + CBO)
│       ├── planner/                     Physical Planner, Fragment Planner
│       ├── coordinator/                 查询调度与执行协调
│       ├── catalog/                     Catalog, Database, Table, Partition, Tablet, Replica
│       ├── transaction/                 事务管理
│       ├── editlog/                     EditLog, Checkpoint
│       ├── raft/                        Raft 共识 (JRaft 集成)
│       ├── tablet/                      TabletChecker, TabletScheduler, ClusterBalancer
│       └── mysql/                       MySQL 协议编解码
│
├── x-adb-be/                            (Backend, 原 x-adb-worker)
│   └── src/main/java/.../be/
│       ├── server/                      BE 启动入口
│       ├── storage/                     存储引擎
│       │   ├── tablet/                  TabletManager, TabletMeta, Rowset
│       │   ├── parquet/                 ParquetReader, ParquetWriter, ParquetWriteConfig
│       │   ├── memtable/               MemTable, 写入缓冲
│       │   ├── compaction/             CompactionManager, CompactionScheduler
│       │   └── snapshot/               Snapshot, Clone
│       ├── execution/                   执行引擎
│       │   ├── pipeline/               Pipeline, PipelineTask, PipelineExecutor
│       │   ├── operator/               所有 Operator 实现
│       │   └── exchange/               跨 BE 数据交换
│       ├── heartbeat/                   心跳汇报
│       └── grpc/                        gRPC 服务实现
│
└── x-adb-integration-tests/             (集成测试)
    └── src/test/java/
        ├── DDLTest.java                 建库建表测试
        ├── InsertTest.java              数据导入测试
        ├── QueryTest.java               查询执行测试
        ├── ReplicationTest.java         副本修复测试
        └── CompactionTest.java          Compaction 测试
```

### 核心依赖

```xml
<!-- Parquet -->
<dependency>
    <groupId>org.apache.parquet</groupId>
    <artifactId>parquet-hadoop</artifactId>
    <version>1.17.0</version>
</dependency>

<!-- Raft 共识 (蚂蚁金服 JRaft) -->
<dependency>
    <groupId>com.alipay.sofa</groupId>
    <artifactId>jraft-core</artifactId>
    <version>1.3.14</version>
</dependency>

<!-- gRPC -->
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-netty-shaded</artifactId>
    <version>1.62.2</version>
</dependency>
<dependency>
    <groupId>io.grpc</groupId>
    <artifactId>grpc-protobuf</artifactId>
    <version>1.62.2</version>
</dependency>

<!-- Netty (MySQL Protocol) -->
<dependency>
    <groupId>io.netty</groupId>
    <artifactId>netty-all</artifactId>
    <version>4.1.107.Final</version>
</dependency>

<!-- RocksDB (BE 端 Tablet 元数据存储) -->
<dependency>
    <groupId>org.rocksdb</groupId>
    <artifactId>rocksdbjni</artifactId>
    <version>9.0.0</version>
</dependency>

<!-- Caffeine Cache -->
<dependency>
    <groupId>com.github.ben-manes.caffeine</groupId>
    <artifactId>caffeine</artifactId>
    <version>3.1.8</version>
</dependency>

<!-- Protobuf (元数据序列化) -->
<dependency>
    <groupId>com.google.protobuf</groupId>
    <artifactId>protobuf-java</artifactId>
    <version>3.25.3</version>
</dependency>

<!-- ANTLR4 (SQL Parser) -->
<dependency>
    <groupId>org.antlr</groupId>
    <artifactId>antlr4-runtime</artifactId>
    <version>4.13.1</version>
</dependency>

<!-- Hadoop (parquet-hadoop 依赖，可用 hadoop-common minimal) -->
<dependency>
    <groupId>org.apache.hadoop</groupId>
    <artifactId>hadoop-common</artifactId>
    <version>3.3.6</version>
    <exclusions>
        <!-- 排除不需要的传递依赖 -->
    </exclusions>
</dependency>
```

---

## 九、分阶段实施路线

### Phase 1: 基础骨架 (3-4 周)

目标：FE + 单 BE 能跑通 CREATE TABLE → INSERT → SELECT 最简路径。

**x-adb-common:**
- DataType 类型系统
- ColumnVector / ColumnBatch
- 基础 Expression (比较、算术、逻辑)

**x-adb-protocol:**
- FE ↔ BE 基础 gRPC proto

**x-adb-fe (单节点，无 HA):**
- MySQL Protocol Server (Netty)：连接握手、COM_QUERY
- SQL Parser (ANTLR4)：CREATE TABLE, INSERT, SELECT
- Analyzer：表名/列名解析
- 简化版 Physical Planner：单 Fragment，不做 Exchange
- Catalog 内存管理：Database → Table → Partition → Tablet
- 简化版 Coordinator：单 BE 调度

**x-adb-be (单节点):**
- BE 启动 + FE 注册
- ParquetWriter：ColumnBatch → Parquet 文件
- ParquetReader：Parquet 文件 → ColumnBatch (含列裁剪)
- MemTable + Flush
- 基础 Operator：ScanSource, FilterOperator
- 简化执行（非 Pipeline，先用同步 Volcano 模型）

### Phase 2: 完整单机查询 (3-4 周)

目标：单 BE 上完整的查询能力。

- 谓词下推到 Parquet（min/max 统计跳过 Row Group）
- HashAggOperator (Sink + Source)
- SortOperator / TopNOperator
- 基本聚合函数：COUNT, SUM, AVG, MIN, MAX
- 分区裁剪
- 元数据持久化（EditLog 写本地文件，单节点无需 Raft）
- Tablet 版本管理（Rowset 版本链）
- 事务管理（单节点简化版）

### Phase 3: 分布式执行 (4-6 周)

目标：多 BE 并行查询。

- Fragment Planner：在 Exchange 边界切分
- ExchangeOperator（Shuffle / Broadcast / Gather）
- BE 间 gRPC 数据交换
- HashJoinOperator (Build Sink + Probe Source)
- 分布式聚合（Local Agg → Exchange → Global Agg）
- 多 BE 协调调度（数据本地性优先）
- 多副本同步写入 + Quorum 提交
- PublishVersion 机制

### Phase 4: 生产化 (4-6 周)

目标：具备生产可用的可靠性和运维能力。

- Pipeline 执行引擎（替代同步 Volcano 模型）
- FE HA：JRaft 集成，EditLog 通过 Raft 复制
- Checkpoint / Image 机制
- TabletChecker + TabletScheduler：自动副本修复
- Clone Task：跨 BE 副本拷贝
- Compaction：Cumulative + Base 两级合并
- 集群负载均衡
- Bloom Filter 谓词下推
- Page Index 细粒度跳过

### Phase 5: 优化与扩展 (持续)

- CBO 优化器（统计信息收集 + 代价模型）
- Colocate Join / Bucket Shuffle Join
- 物化视图
- 动态分区
- 资源管理与查询限流
- Spill to Disk（大查询溢写）
- Stream Load / Broker Load
- Late Materialization
- Bloom Filter / Dictionary 编码优化
