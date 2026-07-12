package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.common.exception.AnalysisException;
import io.github.xinfra.lab.adb.common.exception.MetaException;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.ColocateGroup;
import io.github.xinfra.lab.adb.fe.catalog.ColumnStatistics;
import io.github.xinfra.lab.adb.fe.catalog.DynamicPartitionProperty;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.DistributionInfo;
import io.github.xinfra.lab.adb.fe.catalog.MaterializedView;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.TableStatistics;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.grpc.BeClient;
import io.github.xinfra.lab.adb.fe.optimizer.LogicalOptimizer;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import io.github.xinfra.lab.adb.fe.parser.SqlParser;
import io.github.xinfra.lab.adb.fe.planner.Analyzer;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.QueryPlanner;
import io.github.xinfra.lab.adb.fe.raft.LeaderForwarder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class Coordinator {

    private static final Logger LOG = LoggerFactory.getLogger(Coordinator.class);
    public static final long SLOW_QUERY_THRESHOLD_MS = 1000;

    private final Catalog catalog;
    private final BeClient beClient;
    private final SqlParser sqlParser;
    private final Analyzer analyzer;
    private final QueryPlanner planner;
    private final LogicalOptimizer optimizer;
    private final PlanExecutor planExecutor;
    private final InsertExecutor insertExecutor;
    private final StreamLoadExecutor streamLoadExecutor;
    private final QueryThrottler throttler;
    private volatile String currentDatabase;
    private volatile LeaderForwarder leaderForwarder;

    public Coordinator(Catalog catalog, BeClient beClient) {
        this.catalog = catalog;
        this.beClient = beClient;
        this.sqlParser = new SqlParser();
        this.analyzer = new Analyzer(catalog);
        this.planner = new QueryPlanner(analyzer);
        this.optimizer = new LogicalOptimizer(catalog);
        this.insertExecutor = new InsertExecutor(catalog, beClient);
        this.streamLoadExecutor = new StreamLoadExecutor(catalog, beClient);
        this.planExecutor = new PlanExecutor(catalog, beClient, insertExecutor);
        this.throttler = new QueryThrottler(ResourceGroup.defaultGroup());
    }

    public QueryResult execute(String sql) {
        if (!throttler.acquire()) {
            return QueryResult.error("Query rejected: too many concurrent queries (" +
                    throttler.getRunningQueries() + "/" + throttler.getConcurrencyLimit() + ")");
        }
        long startTime = System.currentTimeMillis();
        try {
            ParsedStatement stmt = sqlParser.parseOne(sql);
            return dispatch(stmt, sql);
        } catch (AnalysisException e) {
            return QueryResult.error("Parse error: " + e.getMessage());
        } finally {
            throttler.release();
            long elapsedMs = System.currentTimeMillis() - startTime;
            String truncatedSql = sql.length() > 200 ? sql.substring(0, 200) + "..." : sql;
            if (elapsedMs >= SLOW_QUERY_THRESHOLD_MS) {
                LOG.warn("Slow query ({}ms): {}", elapsedMs, truncatedSql);
            }
            LOG.debug("Query executed in {}ms: {}", elapsedMs,
                    sql.length() > 100 ? sql.substring(0, 100) + "..." : sql);
        }
    }

    private QueryResult dispatch(ParsedStatement stmt, String sql) {
        try {
            if (leaderForwarder != null && !leaderForwarder.isLeader()) {
                String stmtType = stmt.getClass().getSimpleName();
                if (leaderForwarder.isWriteStatement(stmtType)) {
                    return leaderForwarder.forwardToLeader(sql);
                }
            }

            if (stmt instanceof ParsedStatement.CreateDatabase) {
                return executeCreateDatabase((ParsedStatement.CreateDatabase) stmt);
            } else if (stmt instanceof ParsedStatement.DropDatabase) {
                return executeDropDatabase((ParsedStatement.DropDatabase) stmt);
            } else if (stmt instanceof ParsedStatement.CreateTable) {
                return executeCreateTable((ParsedStatement.CreateTable) stmt);
            } else if (stmt instanceof ParsedStatement.DropTable) {
                return executeDropTable((ParsedStatement.DropTable) stmt);
            } else if (stmt instanceof ParsedStatement.AlterTable) {
                return executeAlterTable((ParsedStatement.AlterTable) stmt);
            } else if (stmt instanceof ParsedStatement.UseDatabase) {
                return executeUseDatabase((ParsedStatement.UseDatabase) stmt);
            } else if (stmt instanceof ParsedStatement.ShowDatabases) {
                return executeShowDatabases();
            } else if (stmt instanceof ParsedStatement.ShowTables) {
                return executeShowTables((ParsedStatement.ShowTables) stmt);
            } else if (stmt instanceof ParsedStatement.UnionStatement) {
                return executePlan((ParsedStatement.UnionStatement) stmt);
            } else if (stmt instanceof ParsedStatement.SelectStatement) {
                return executePlan((ParsedStatement.SelectStatement) stmt);
            } else if (stmt instanceof ParsedStatement.InsertStatement) {
                return executePlan((ParsedStatement.InsertStatement) stmt);
            } else if (stmt instanceof ParsedStatement.UpdateStatement) {
                return executeUpdate((ParsedStatement.UpdateStatement) stmt);
            } else if (stmt instanceof ParsedStatement.DeleteStatement) {
                return executeDelete((ParsedStatement.DeleteStatement) stmt);
            } else if (stmt instanceof ParsedStatement.AnalyzeTable) {
                return executeAnalyzeTable((ParsedStatement.AnalyzeTable) stmt);
            } else if (stmt instanceof ParsedStatement.ShowProcessList) {
                return executeShowProcessList();
            } else if (stmt instanceof ParsedStatement.CreateMaterializedView) {
                return executeCreateMaterializedView((ParsedStatement.CreateMaterializedView) stmt);
            } else if (stmt instanceof ParsedStatement.DropMaterializedView) {
                return executeDropMaterializedView((ParsedStatement.DropMaterializedView) stmt);
            } else if (stmt instanceof ParsedStatement.LoadDataStatement) {
                return streamLoadExecutor.execute(currentDatabase, (ParsedStatement.LoadDataStatement) stmt);
            } else if (stmt instanceof ParsedStatement.ExplainStatement) {
                return executeExplain((ParsedStatement.ExplainStatement) stmt);
            } else if (stmt instanceof ParsedStatement.DescribeTable) {
                return executeDescribeTable((ParsedStatement.DescribeTable) stmt);
            } else if (stmt instanceof ParsedStatement.ShowCreateTable) {
                return executeShowCreateTable((ParsedStatement.ShowCreateTable) stmt);
            } else if (stmt instanceof ParsedStatement.TruncateTable) {
                return executeTruncateTable((ParsedStatement.TruncateTable) stmt);
            } else if (stmt instanceof ParsedStatement.ShowBackends) {
                return executeShowBackends();
            } else if (stmt instanceof ParsedStatement.ShowTabletStatus) {
                return executeShowTabletStatus((ParsedStatement.ShowTabletStatus) stmt);
            }
            return QueryResult.error("Unsupported statement type");
        } catch (MetaException | AnalysisException e) {
            return QueryResult.error(e.getMessage());
        }
    }

    private QueryResult executePlan(ParsedStatement.UnionStatement stmt) throws AnalysisException {
        for (ParsedStatement.SelectStatement select : stmt.getSelects()) {
            analyzer.analyzeSelect(currentDatabase, select);
        }
        PlanNode plan = planner.planUnion(currentDatabase, stmt);
        plan = optimizer.optimize(plan);
        LOG.debug("Optimized union plan:\n{}", plan.explain(0));
        return planExecutor.execute(plan);
    }

    private QueryResult executePlan(ParsedStatement.SelectStatement stmt) throws AnalysisException {
        analyzer.analyzeSelect(currentDatabase, stmt);
        PlanNode plan = planner.planSelect(currentDatabase, stmt);
        plan = optimizer.optimize(plan);
        LOG.debug("Optimized plan:\n{}", plan.explain(0));
        return planExecutor.execute(plan);
    }

    private QueryResult executePlan(ParsedStatement.InsertStatement stmt) throws AnalysisException {
        analyzer.analyzeInsert(currentDatabase, stmt);
        PlanNode plan = planner.planInsert(currentDatabase, stmt);
        return planExecutor.execute(plan);
    }

    private QueryResult executeUpdate(ParsedStatement.UpdateStatement stmt) throws AnalysisException {
        analyzer.analyzeUpdate(currentDatabase, stmt);
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        return insertExecutor.executeUpdate(dbName, stmt);
    }

    private QueryResult executeDelete(ParsedStatement.DeleteStatement stmt) throws AnalysisException {
        analyzer.analyzeDelete(currentDatabase, stmt);
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        return insertExecutor.executeDelete(dbName, stmt);
    }

    private QueryResult executeCreateDatabase(ParsedStatement.CreateDatabase stmt) throws MetaException {
        catalog.createDatabase(stmt.getDatabaseName(), stmt.isIfNotExists());
        return QueryResult.ok("Database created");
    }

    private QueryResult executeDropDatabase(ParsedStatement.DropDatabase stmt) throws MetaException {
        catalog.dropDatabase(stmt.getDatabaseName(), stmt.isIfExists());
        return QueryResult.ok("Database dropped");
    }

    private QueryResult executeCreateTable(ParsedStatement.CreateTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Table table = catalog.createTable(dbName, stmt);

        String colocateGroupName = stmt.getColocateGroup();
        if (colocateGroupName != null) {
            List<DataType> distColumnTypes = new ArrayList<>();
            for (String colName : table.getDistributionInfo().getDistributionColumns()) {
                for (int i = 0; i < table.getSchema().getColumnCount(); i++) {
                    if (table.getSchema().getColumn(i).getName().equalsIgnoreCase(colName)) {
                        distColumnTypes.add(table.getSchema().getColumn(i).getDataType());
                        break;
                    }
                }
            }
            ColocateGroup group = catalog.getColocateGroup(colocateGroupName);
            if (group != null) {
                if (!group.isCompatible(distColumnTypes, table.getDistributionInfo().getBuckets())) {
                    return QueryResult.error("Colocate group '" + colocateGroupName
                            + "' is incompatible: distribution columns or buckets mismatch");
                }
            } else {
                group = catalog.createColocateGroup(colocateGroupName, distColumnTypes,
                        table.getDistributionInfo().getBuckets());
            }
            group.addTable(table.getTableId());
            table.setColocateGroup(colocateGroupName);
        }

        if (!stmt.getProperties().isEmpty()) {
            DynamicPartitionProperty dynProp = DynamicPartitionProperty.fromProperties(stmt.getProperties());
            if (dynProp != null) {
                table.setDynamicPartitionProperty(dynProp);
            }
        }

        Collection<Backend> backends = catalog.getAliveBackends();
        if (backends.isEmpty()) return QueryResult.error("No alive backends");

        List<Backend> backendList = new ArrayList<>(backends);
        int buckets = table.getDistributionInfo().getBuckets();
        int replicationFactor = Math.min(3, backendList.size());

        List<ParsedStatement.PartitionDef> partitionDefs = stmt.getPartitionDefs();
        if (partitionDefs != null && !partitionDefs.isEmpty()) {
            for (ParsedStatement.PartitionDef pDef : partitionDefs) {
                Partition partition = new Partition(catalog.nextId(), pDef.getName(),
                        pDef.getUpperBound());
                createTabletsForPartition(partition, buckets, replicationFactor, backendList,
                        table, stmt);
                table.addPartition(partition);
            }
        } else {
            Partition partition = new Partition(catalog.nextId(), table.getName());
            createTabletsForPartition(partition, buckets, replicationFactor, backendList,
                    table, stmt);
            table.addPartition(partition);
        }

        try {
            Database db = catalog.getDatabase(dbName);
            catalog.logCreateTable(db, table);
        } catch (Exception e) {
            LOG.warn("Failed to log create table edit: {}", e.getMessage());
        }

        return QueryResult.ok("Table created with " + buckets + " tablets");
    }

    private void createTabletsForPartition(Partition partition, int buckets, int replicationFactor,
                                              List<Backend> backendList, Table table,
                                              ParsedStatement.CreateTable stmt) {
        for (int i = 0; i < buckets; i++) {
            Tablet tablet = new Tablet(catalog.nextId());
            for (int r = 0; r < replicationFactor; r++) {
                int backendIdx = (i + r) % backendList.size();
                Backend backend = backendList.get(backendIdx);

                Replica replica = new Replica(catalog.nextId(), backend.getId());
                tablet.addReplica(replica);

                java.util.Map<String, String> tabletProps = null;
                if (!stmt.getProperties().isEmpty()) {
                    tabletProps = new java.util.HashMap<>();
                    String dictCols = stmt.getProperties().get("dictionary_columns");
                    if (dictCols != null) tabletProps.put("dictionary_columns", dictCols);
                    String compression = stmt.getProperties().get("compression");
                    if (compression != null) tabletProps.put("compression", compression);
                }
                beClient.createTablet(backend.getHost(), backend.getPort(),
                        tablet.getTabletId(), table.getSchema(), table.getKeysType(), table.getSchemaHash(),
                        tabletProps, table.getKeyColumns());
            }
            partition.addTablet(tablet);
        }
    }

    private QueryResult executeAlterTable(ParsedStatement.AlterTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        catalog.alterTable(dbName, stmt);

        Table table = catalog.getDatabase(dbName).getTable(stmt.getTableName());
        TableSchema newSchema = table.getSchema();

        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend != null && backend.isAlive()) {
                        try {
                            beClient.alterTablet(backend.getHost(), backend.getPort(),
                                    tablet.getTabletId(), newSchema);
                        } catch (Exception e) {
                            LOG.warn("Failed to alter tablet {} on backend {}: {}",
                                    tablet.getTabletId(), backend.getId(), e.getMessage());
                        }
                    }
                }
            }
        }

        String action = stmt.getAlterType() == ParsedStatement.AlterTable.AlterType.ADD_COLUMN
                ? "Column added" : "Column dropped";
        return QueryResult.ok(action);
    }

    private QueryResult executeDropTable(ParsedStatement.DropTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table != null) {
            for (Tablet tablet : table.getAllTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend != null && backend.isAlive()) {
                        try {
                            beClient.dropTablet(backend.getHost(), backend.getPort(), tablet.getTabletId());
                        } catch (Exception e) {
                            LOG.warn("Failed to drop tablet {} on backend {}", tablet.getTabletId(), backend, e);
                        }
                    }
                }
            }
        }
        catalog.dropTable(dbName, stmt.getTableName(), stmt.isIfExists());
        return QueryResult.ok("Table dropped");
    }

    private QueryResult executeUseDatabase(ParsedStatement.UseDatabase stmt) throws MetaException {
        catalog.getDatabase(stmt.getDatabaseName());
        this.currentDatabase = stmt.getDatabaseName();
        return QueryResult.ok("Database changed");
    }

    private QueryResult executeShowDatabases() {
        Collection<String> names = catalog.getDatabaseNames();
        TableSchema schema = TableSchema.builder().addColumn("Database", DataType.VARCHAR).build();
        ColumnVector col = VectorFactory.create(DataType.VARCHAR, names.size());
        for (String name : names) col.appendString(name);
        ColumnBatch batch = new ColumnBatch(schema, new ColumnVector[]{col}, names.size());
        return QueryResult.data(schema, Collections.singletonList(batch));
    }

    private QueryResult executeShowTables(ParsedStatement.ShowTables stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Collection<Table> tables = db.getTables();
        TableSchema schema = TableSchema.builder().addColumn("Table", DataType.VARCHAR).build();
        ColumnVector col = VectorFactory.create(DataType.VARCHAR, tables.size());
        for (Table t : tables) col.appendString(t.getName());
        ColumnBatch batch = new ColumnBatch(schema, new ColumnVector[]{col}, tables.size());
        return QueryResult.data(schema, Collections.singletonList(batch));
    }

    private QueryResult executeShowProcessList() {
        TableSchema schema = TableSchema.builder()
                .addColumn("Running", DataType.INT)
                .addColumn("Limit", DataType.INT)
                .addColumn("Total", DataType.INT)
                .addColumn("Rejected", DataType.INT)
                .build();
        ColumnVector[] cols = new ColumnVector[4];
        cols[0] = VectorFactory.create(DataType.INT, 1);
        cols[1] = VectorFactory.create(DataType.INT, 1);
        cols[2] = VectorFactory.create(DataType.INT, 1);
        cols[3] = VectorFactory.create(DataType.INT, 1);
        cols[0].appendInt(throttler.getRunningQueries());
        cols[1].appendInt(throttler.getConcurrencyLimit());
        cols[2].appendInt(throttler.getTotalQueries());
        cols[3].appendInt(throttler.getRejectedQueries());
        ColumnBatch batch = new ColumnBatch(schema, cols, 1);
        return QueryResult.data(schema, Collections.singletonList(batch));
    }

    private QueryResult executeAnalyzeTable(ParsedStatement.AnalyzeTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Table table = catalog.getDatabase(dbName).getTable(stmt.getTableName());
        if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

        TableStatistics stats = table.getStatistics();
        long totalRows = 0;
        long totalSize = 0;

        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                Replica replica = tablet.selectReadReplica(catalog::getBackend);
                if (replica == null) continue;

                Backend backend = catalog.getBackend(replica.getBackendId());
                if (backend == null || !backend.isAlive()) continue;

                try {
                    java.util.List<String> allColumns = new ArrayList<>();
                    for (int i = 0; i < table.getSchema().getColumnCount(); i++) {
                        allColumns.add(table.getSchema().getColumn(i).getName());
                    }

                    java.util.List<ColumnBatch> batches = beClient.executeFragment(
                            backend.getHost(), backend.getPort(),
                            "analyze_" + System.nanoTime(),
                            tablet.getTabletId(), partition.getVisibleVersion(),
                            allColumns, null, 0);

                    for (ColumnBatch batch : batches) {
                        totalRows += batch.getRowCount();

                        for (int c = 0; c < batch.getColumnCount(); c++) {
                            String colName = allColumns.get(c);
                            ColumnStatistics colStats = stats.getColumnStats(colName);
                            if (colStats == null) {
                                colStats = new ColumnStatistics(colName);
                                stats.setColumnStats(colName, colStats);
                            }

                            ColumnVector vec = batch.getColumn(c);
                            long nulls = 0;
                            java.util.HashSet<Object> distinctVals = new java.util.HashSet<>();
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                if (vec.isNull(row)) {
                                    nulls++;
                                } else {
                                    distinctVals.add(getVectorValue(vec, row));
                                }
                            }
                            colStats.setNullCount(colStats.getNullCount() + nulls);
                            colStats.setNdv(Math.max(colStats.getNdv(), distinctVals.size()));
                        }
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to analyze tablet {}: {}", tablet.getTabletId(), e.getMessage());
                }
            }
        }

        stats.setRowCount(totalRows);
        stats.setLastAnalyzeTime(System.currentTimeMillis());
        return QueryResult.ok("Analyzed " + stmt.getTableName() + ": " + totalRows + " rows");
    }

    private Object getVectorValue(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case INT: return vec.getInt(row);
            case BIGINT: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return vec.getString(row);
            case BOOLEAN: return vec.getBoolean(row);
            default: return vec.getString(row);
        }
    }

    private QueryResult executeCreateMaterializedView(ParsedStatement.CreateMaterializedView stmt)
            throws MetaException, AnalysisException {
        ParsedStatement.SelectStatement selectStmt = stmt.getSelectStatement();
        ParsedStatement.TableRef tableRef = selectStmt.getTableRef();

        String dbName = tableRef.getDatabaseName() != null ? tableRef.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table baseTable = db.getTable(tableRef.getTableName());
        if (baseTable == null) return QueryResult.error("Base table not found: " + tableRef.getTableName());

        if (baseTable.getMaterializedView(stmt.getMvName()) != null) {
            return QueryResult.error("Materialized view already exists: " + stmt.getMvName());
        }

        if (selectStmt.getGroupBy() == null || selectStmt.getGroupBy().isEmpty()) {
            return QueryResult.error("Materialized view requires GROUP BY clause");
        }

        List<String> groupByColumns = new ArrayList<>();
        for (Expr gbExpr : selectStmt.getGroupBy()) {
            if (gbExpr instanceof ColumnRef) {
                groupByColumns.add(((ColumnRef) gbExpr).getColumnName());
            } else {
                return QueryResult.error("GROUP BY must reference columns directly");
            }
        }

        List<MaterializedView.AggregateSpec> aggregates = new ArrayList<>();
        TableSchema.Builder mvSchemaBuilder = TableSchema.builder();

        for (String gbCol : groupByColumns) {
            ColumnDefinition baseDef = findColumn(baseTable.getSchema(), gbCol);
            if (baseDef == null) return QueryResult.error("Group-by column not found: " + gbCol);
            mvSchemaBuilder.addColumn(new ColumnDefinition(gbCol, baseDef.getDataType(),
                    baseDef.isNullable(), null, baseDef.getMaxLength()));
        }

        for (ParsedStatement.SelectItem item : selectStmt.getSelectItems()) {
            if (item.isStar()) continue;
            Expr expr = item.getExpr();
            if (expr instanceof FunctionCallExpr) {
                FunctionCallExpr funcExpr = (FunctionCallExpr) expr;
                String funcName = funcExpr.getFunctionName().toUpperCase();
                String sourceCol = null;
                if (!funcExpr.isStar() && funcExpr.getArgs() != null && !funcExpr.getArgs().isEmpty()) {
                    Expr arg = funcExpr.getArgs().get(0);
                    if (arg instanceof ColumnRef) {
                        sourceCol = ((ColumnRef) arg).getColumnName();
                    }
                }

                String mvColName = item.getAlias() != null ? item.getAlias() :
                        funcName.toLowerCase() + "_" + (sourceCol != null ? sourceCol : "star");
                DataType mvColType = resolveAggResultType(funcName, sourceCol, baseTable.getSchema());
                mvSchemaBuilder.addColumn(new ColumnDefinition(mvColName, mvColType, true, null, 0));
                aggregates.add(new MaterializedView.AggregateSpec(funcName, sourceCol, mvColName));
            }
        }

        if (aggregates.isEmpty()) {
            return QueryResult.error("Materialized view must contain at least one aggregate function");
        }

        TableSchema mvSchema = mvSchemaBuilder.build();
        MaterializedView mv = new MaterializedView(catalog.nextId(), stmt.getMvName(),
                baseTable.getTableId(), mvSchema, groupByColumns, aggregates);

        Collection<Backend> backends = catalog.getAliveBackends();
        if (backends.isEmpty()) return QueryResult.error("No alive backends");

        List<Backend> backendList = new ArrayList<>(backends);
        int mvBuckets = baseTable.getDistributionInfo().getBuckets();
        int replicationFactor = Math.min(3, backendList.size());

        DistributionInfo mvDistInfo = new DistributionInfo(groupByColumns, mvBuckets);
        Table mvTable = new Table(catalog.nextId(), "__mv_" + stmt.getMvName(),
                mvSchema, KeysType.AGGREGATE_KEYS, groupByColumns, mvDistInfo, mvSchema.hashCode());

        Partition mvPartition = new Partition(catalog.nextId(), "__mv_" + stmt.getMvName());
        for (int i = 0; i < mvBuckets; i++) {
            Tablet tablet = new Tablet(catalog.nextId());
            for (int r = 0; r < replicationFactor; r++) {
                int backendIdx = (i + r) % backendList.size();
                Backend backend = backendList.get(backendIdx);
                Replica replica = new Replica(catalog.nextId(), backend.getId());
                tablet.addReplica(replica);
                beClient.createTablet(backend.getHost(), backend.getPort(),
                        tablet.getTabletId(), mvSchema, KeysType.AGGREGATE_KEYS, mvSchema.hashCode());
            }
            mvPartition.addTablet(tablet);
        }
        mvTable.addPartition(mvPartition);
        mv.setMvTable(mvTable);

        baseTable.addMaterializedView(mv);
        return QueryResult.ok("Materialized view '" + stmt.getMvName() + "' created");
    }

    private QueryResult executeDropMaterializedView(ParsedStatement.DropMaterializedView stmt)
            throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

        MaterializedView mv = table.getMaterializedView(stmt.getMvName());
        if (mv == null) return QueryResult.error("Materialized view not found: " + stmt.getMvName());

        if (mv.getMvTable() != null) {
            for (Tablet tablet : mv.getMvTable().getAllTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend != null && backend.isAlive()) {
                        try {
                            beClient.dropTablet(backend.getHost(), backend.getPort(), tablet.getTabletId());
                        } catch (Exception e) {
                            LOG.warn("Failed to drop MV tablet {}: {}", tablet.getTabletId(), e.getMessage());
                        }
                    }
                }
            }
        }

        table.removeMaterializedView(stmt.getMvName());
        return QueryResult.ok("Materialized view '" + stmt.getMvName() + "' dropped");
    }

    private ColumnDefinition findColumn(TableSchema schema, String name) {
        for (int i = 0; i < schema.getColumnCount(); i++) {
            if (schema.getColumn(i).getName().equalsIgnoreCase(name)) {
                return schema.getColumn(i);
            }
        }
        return null;
    }

    private DataType resolveAggResultType(String funcName, String sourceCol, TableSchema schema) {
        switch (funcName) {
            case "COUNT":
                return DataType.BIGINT;
            case "SUM":
                if (sourceCol != null) {
                    ColumnDefinition col = findColumn(schema, sourceCol);
                    if (col != null) {
                        if (col.getDataType() == DataType.INT) return DataType.BIGINT;
                        if (col.getDataType() == DataType.FLOAT) return DataType.DOUBLE;
                        return col.getDataType();
                    }
                }
                return DataType.DOUBLE;
            case "MIN":
            case "MAX":
                if (sourceCol != null) {
                    ColumnDefinition col = findColumn(schema, sourceCol);
                    if (col != null) return col.getDataType();
                }
                return DataType.DOUBLE;
            case "AVG":
                return DataType.DOUBLE;
            default:
                return DataType.DOUBLE;
        }
    }

    private QueryResult executeExplain(ParsedStatement.ExplainStatement stmt) throws AnalysisException {
        ParsedStatement inner = stmt.getInnerStatement();
        PlanNode plan;
        if (inner instanceof ParsedStatement.UnionStatement) {
            ParsedStatement.UnionStatement us = (ParsedStatement.UnionStatement) inner;
            for (ParsedStatement.SelectStatement s : us.getSelects()) {
                analyzer.analyzeSelect(currentDatabase, s);
            }
            plan = planner.planUnion(currentDatabase, us);
        } else if (inner instanceof ParsedStatement.SelectStatement) {
            ParsedStatement.SelectStatement ss = (ParsedStatement.SelectStatement) inner;
            analyzer.analyzeSelect(currentDatabase, ss);
            plan = planner.planSelect(currentDatabase, ss);
        } else {
            return QueryResult.error("EXPLAIN only supports SELECT statements");
        }
        plan = optimizer.optimize(plan);
        String explainStr = plan.explain(0);

        TableSchema schema = TableSchema.builder().addColumn("Explain", DataType.VARCHAR).build();
        ColumnVector col = VectorFactory.create(DataType.VARCHAR, 1);
        col.appendString(explainStr);
        ColumnBatch batch = new ColumnBatch(schema, new ColumnVector[]{col}, 1);
        return QueryResult.data(schema, Collections.singletonList(batch));
    }

    private QueryResult executeDescribeTable(ParsedStatement.DescribeTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

        TableSchema tableSchema = table.getSchema();
        List<String> keyColumns = table.getKeyColumns();
        int colCount = tableSchema.getColumnCount();

        TableSchema resultSchema = TableSchema.builder()
                .addColumn("Field", DataType.VARCHAR)
                .addColumn("Type", DataType.VARCHAR)
                .addColumn("Null", DataType.VARCHAR)
                .addColumn("Key", DataType.VARCHAR)
                .addColumn("Default", DataType.VARCHAR)
                .build();

        ColumnVector fieldCol = VectorFactory.create(DataType.VARCHAR, colCount);
        ColumnVector typeCol = VectorFactory.create(DataType.VARCHAR, colCount);
        ColumnVector nullCol = VectorFactory.create(DataType.VARCHAR, colCount);
        ColumnVector keyCol = VectorFactory.create(DataType.VARCHAR, colCount);
        ColumnVector defaultCol = VectorFactory.create(DataType.VARCHAR, colCount);

        for (int i = 0; i < colCount; i++) {
            ColumnDefinition col = tableSchema.getColumn(i);
            fieldCol.appendString(col.getName());
            String typeName = col.getDataType().name();
            if (col.getMaxLength() > 0) {
                typeName += "(" + col.getMaxLength() + ")";
            }
            typeCol.appendString(typeName);
            nullCol.appendString(col.isNullable() ? "YES" : "NO");
            boolean isKey = keyColumns != null && keyColumns.contains(col.getName());
            keyCol.appendString(isKey ? "YES" : "NO");
            defaultCol.appendString(col.getDefaultValue() != null ? col.getDefaultValue() : "NULL");
        }

        ColumnBatch batch = new ColumnBatch(resultSchema,
                new ColumnVector[]{fieldCol, typeCol, nullCol, keyCol, defaultCol}, colCount);
        return QueryResult.data(resultSchema, Collections.singletonList(batch));
    }

    private QueryResult executeShowCreateTable(ParsedStatement.ShowCreateTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

        StringBuilder ddl = new StringBuilder();
        ddl.append("CREATE TABLE ").append(table.getName()).append(" (\n");

        TableSchema schema = table.getSchema();
        for (int i = 0; i < schema.getColumnCount(); i++) {
            if (i > 0) ddl.append(",\n");
            ColumnDefinition col = schema.getColumn(i);
            ddl.append("  ").append(col.getName()).append(" ").append(col.getDataType().name());
            if (col.getMaxLength() > 0) {
                ddl.append("(").append(col.getMaxLength()).append(")");
            }
            if (!col.isNullable()) {
                ddl.append(" NOT NULL");
            }
        }
        ddl.append("\n)");

        KeysType keysType = table.getKeysType();
        if (keysType != null && keysType != KeysType.DUPLICATE_KEYS) {
            ddl.append("\n").append(keysType.name().replace("_", " "));
            if (table.getKeyColumns() != null && !table.getKeyColumns().isEmpty()) {
                ddl.append(" (").append(String.join(", ", table.getKeyColumns())).append(")");
            }
        }

        DistributionInfo distInfo = table.getDistributionInfo();
        if (distInfo != null) {
            ddl.append("\nDISTRIBUTED BY HASH(")
                    .append(String.join(", ", distInfo.getDistributionColumns()))
                    .append(") BUCKETS ").append(distInfo.getBuckets());
        }

        TableSchema resultSchema = TableSchema.builder()
                .addColumn("Table", DataType.VARCHAR)
                .addColumn("Create Table", DataType.VARCHAR)
                .build();

        ColumnVector nameCol = VectorFactory.create(DataType.VARCHAR, 1);
        nameCol.appendString(table.getName());
        ColumnVector ddlCol = VectorFactory.create(DataType.VARCHAR, 1);
        ddlCol.appendString(ddl.toString());

        ColumnBatch batch = new ColumnBatch(resultSchema,
                new ColumnVector[]{nameCol, ddlCol}, 1);
        return QueryResult.data(resultSchema, Collections.singletonList(batch));
    }

    private QueryResult executeTruncateTable(ParsedStatement.TruncateTable stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    if (backend != null && backend.isAlive()) {
                        try {
                            beClient.truncateTablet(backend.getHost(), backend.getPort(),
                                    tablet.getTabletId());
                        } catch (Exception e) {
                            LOG.warn("Failed to truncate tablet {} on backend {}: {}",
                                    tablet.getTabletId(), backend.getId(), e.getMessage());
                        }
                    }
                }
            }
            partition.setVisibleVersion(0);
        }

        return QueryResult.ok("Table truncated");
    }

    private QueryResult executeShowBackends() {
        Collection<Backend> backends = catalog.getAllBackends();
        int count = backends.size();

        TableSchema schema = TableSchema.builder()
                .addColumn("BackendId", DataType.BIGINT)
                .addColumn("Host", DataType.VARCHAR)
                .addColumn("Port", DataType.INT)
                .addColumn("Alive", DataType.VARCHAR)
                .addColumn("LastHeartbeat", DataType.VARCHAR)
                .addColumn("UsedCapacity", DataType.VARCHAR)
                .addColumn("TotalCapacity", DataType.VARCHAR)
                .addColumn("DiskUsage", DataType.VARCHAR)
                .build();

        ColumnVector idCol = VectorFactory.create(DataType.BIGINT, count);
        ColumnVector hostCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector portCol = VectorFactory.create(DataType.INT, count);
        ColumnVector aliveCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector hbCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector usedCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector totalCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector diskCol = VectorFactory.create(DataType.VARCHAR, count);

        long now = System.currentTimeMillis();
        for (Backend b : backends) {
            idCol.appendLong(b.getId());
            hostCol.appendString(b.getHost());
            portCol.appendInt(b.getPort());
            aliveCol.appendString(b.isAlive() ? "true" : "false");
            long agoSec = (now - b.getLastHeartbeat()) / 1000;
            hbCol.appendString(agoSec + "s ago");
            usedCol.appendString(formatBytes(b.getUsedCapacityBytes()));
            totalCol.appendString(formatBytes(b.getTotalCapacityBytes()));
            diskCol.appendString(String.format("%.1f%%", b.getDiskUsagePercent()));
        }

        ColumnBatch batch = new ColumnBatch(schema,
                new ColumnVector[]{idCol, hostCol, portCol, aliveCol, hbCol, usedCol, totalCol, diskCol}, count);
        return QueryResult.data(schema, Collections.singletonList(batch));
    }

    private String formatBytes(long bytes) {
        if (bytes <= 0) return "0 B";
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.1f KB", bytes / 1024.0);
        if (bytes < 1024 * 1024 * 1024) return String.format("%.1f MB", bytes / (1024.0 * 1024));
        return String.format("%.1f GB", bytes / (1024.0 * 1024 * 1024));
    }

    private QueryResult executeShowTabletStatus(ParsedStatement.ShowTabletStatus stmt) throws MetaException {
        String dbName = stmt.getDatabaseName() != null ? stmt.getDatabaseName() : currentDatabase;
        if (dbName == null) return QueryResult.error("No database selected");

        Database db = catalog.getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table == null) return QueryResult.error("Table not found: " + stmt.getTableName());

        TableSchema schema = TableSchema.builder()
                .addColumn("TabletId", DataType.BIGINT)
                .addColumn("Partition", DataType.VARCHAR)
                .addColumn("BackendId", DataType.BIGINT)
                .addColumn("Host", DataType.VARCHAR)
                .addColumn("Alive", DataType.VARCHAR)
                .addColumn("Version", DataType.BIGINT)
                .build();

        List<Long> tabletIds = new ArrayList<>();
        List<String> partNames = new ArrayList<>();
        List<Long> backendIds = new ArrayList<>();
        List<String> hosts = new ArrayList<>();
        List<String> alives = new ArrayList<>();
        List<Long> versions = new ArrayList<>();

        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                for (Replica replica : tablet.getReplicas()) {
                    tabletIds.add(tablet.getTabletId());
                    partNames.add(partition.getName());
                    backendIds.add(replica.getBackendId());
                    Backend backend = catalog.getBackend(replica.getBackendId());
                    hosts.add(backend != null ? backend.getHost() + ":" + backend.getPort() : "unknown");
                    alives.add(backend != null && backend.isAlive() ? "true" : "false");
                    versions.add(partition.getVisibleVersion());
                }
            }
        }

        int count = tabletIds.size();
        ColumnVector tabletIdCol = VectorFactory.create(DataType.BIGINT, count);
        ColumnVector partCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector beIdCol = VectorFactory.create(DataType.BIGINT, count);
        ColumnVector hostCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector aliveCol = VectorFactory.create(DataType.VARCHAR, count);
        ColumnVector versionCol = VectorFactory.create(DataType.BIGINT, count);

        for (int i = 0; i < count; i++) {
            tabletIdCol.appendLong(tabletIds.get(i));
            partCol.appendString(partNames.get(i));
            beIdCol.appendLong(backendIds.get(i));
            hostCol.appendString(hosts.get(i));
            aliveCol.appendString(alives.get(i));
            versionCol.appendLong(versions.get(i));
        }

        ColumnBatch batch = new ColumnBatch(schema,
                new ColumnVector[]{tabletIdCol, partCol, beIdCol, hostCol, aliveCol, versionCol}, count);
        return QueryResult.data(schema, Collections.singletonList(batch));
    }

    public String getCurrentDatabase() { return currentDatabase; }
    public void setCurrentDatabase(String db) { this.currentDatabase = db; }
    public Catalog getCatalog() { return catalog; }
    public void setLeaderForwarder(LeaderForwarder forwarder) { this.leaderForwarder = forwarder; }
}
