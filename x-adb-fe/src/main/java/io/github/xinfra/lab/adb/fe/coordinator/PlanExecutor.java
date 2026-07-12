package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.common.expr.BatchFilter;
import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.ExprEvaluator;
import io.github.xinfra.lab.adb.common.expr.ExprSerializer;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;
import io.github.xinfra.lab.adb.common.expr.SelectionVector;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.grpc.BeClient;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import io.github.xinfra.lab.adb.fe.planner.AggregateNode;
import io.github.xinfra.lab.adb.fe.planner.FilterNode;
import io.github.xinfra.lab.adb.fe.planner.Fragment;
import io.github.xinfra.lab.adb.fe.planner.FragmentInstance;
import io.github.xinfra.lab.adb.fe.planner.FragmentPlanner;
import io.github.xinfra.lab.adb.fe.planner.InsertNode;
import io.github.xinfra.lab.adb.fe.planner.JoinNode;
import io.github.xinfra.lab.adb.fe.planner.LimitNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ProjectNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;
import io.github.xinfra.lab.adb.fe.planner.SortNode;
import io.github.xinfra.lab.adb.fe.planner.TopNNode;
import io.github.xinfra.lab.adb.fe.planner.UnionNode;
import io.github.xinfra.lab.adb.protocol.PAggFunction;
import io.github.xinfra.lab.adb.protocol.PAggregateInfo;
import io.github.xinfra.lab.adb.protocol.PBroadcastJoinInfo;
import io.github.xinfra.lab.adb.protocol.PColumnBatchData;
import io.github.xinfra.lab.adb.protocol.PColumnDefinition;
import io.github.xinfra.lab.adb.protocol.PDataType;
import io.github.xinfra.lab.adb.protocol.PExchangeTarget;
import io.github.xinfra.lab.adb.protocol.PExpr;
import io.github.xinfra.lab.adb.protocol.PTableSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class PlanExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(PlanExecutor.class);
    public static final long QUERY_TIMEOUT_MS = 30_000;

    private final Catalog catalog;
    private final BeClient beClient;
    private final InsertExecutor insertExecutor;
    private final ExecutorService fragmentPool;

    public PlanExecutor(Catalog catalog, BeClient beClient, InsertExecutor insertExecutor) {
        this.catalog = catalog;
        this.beClient = beClient;
        this.insertExecutor = insertExecutor;
        this.fragmentPool = Executors.newFixedThreadPool(
                Math.max(2, Runtime.getRuntime().availableProcessors()),
                r -> { Thread t = new Thread(r, "fragment-dispatch"); t.setDaemon(true); return t; });
    }

    public QueryResult execute(PlanNode plan) {
        try {
            if (plan instanceof InsertNode) {
                return executeInsert((InsertNode) plan);
            }
            List<ColumnBatch> result = executePlan(plan);
            TableSchema schema = plan.getOutputSchema();
            return QueryResult.data(schema, result);
        } catch (Exception e) {
            LOG.error("Plan execution failed", e);
            return QueryResult.error(e.getMessage());
        }
    }

    private List<ColumnBatch> executePlan(PlanNode node) {
        if (node instanceof ScanNode) return executeScan((ScanNode) node);
        if (node instanceof FilterNode) return executeFilter((FilterNode) node);
        if (node instanceof ProjectNode) return executeProject((ProjectNode) node);
        if (node instanceof AggregateNode) return executeAggregate((AggregateNode) node);
        if (node instanceof TopNNode) return executeTopN((TopNNode) node);
        if (node instanceof SortNode) return executeSort((SortNode) node);
        if (node instanceof LimitNode) return executeLimit((LimitNode) node);
        if (node instanceof JoinNode) return executeJoin((JoinNode) node);
        if (node instanceof UnionNode) return executeUnion((UnionNode) node);
        throw new RuntimeException("Unknown plan node: " + node.getClass().getSimpleName());
    }

    private List<ColumnBatch> executeScan(ScanNode node) {
        Table table;
        try {
            table = catalog.getDatabase(node.getDatabaseName()).getTable(node.getTableName());
        } catch (Exception e) {
            throw new RuntimeException(e.getMessage(), e);
        }
        String queryId = UUID.randomUUID().toString();

        List<Partition> candidatePartitions = table.getPartitions();
        if (table.isRangePartitioned() && node.getPredicate() != null) {
            candidatePartitions = prunePartitions(table, node.getPredicate());
        }

        List<CompletableFuture<List<ColumnBatch>>> futures = new ArrayList<>();
        for (Partition partition : candidatePartitions) {
            for (Tablet tablet : partition.getTablets()) {
                Replica replica = tablet.selectReadReplica(catalog::getBackend);
                if (replica == null) continue;

                Backend backend = catalog.getBackend(replica.getBackendId());
                long tabletId = tablet.getTabletId();
                long version = partition.getVisibleVersion();

                futures.add(CompletableFuture.supplyAsync(() ->
                        beClient.executeFragment(
                                backend.getHost(), backend.getPort(), queryId,
                                tabletId, version,
                                node.getRequiredColumns(), node.getPredicate(), -1),
                        fragmentPool));
            }
        }

        List<ColumnBatch> allBatches = new ArrayList<>();
        for (CompletableFuture<List<ColumnBatch>> future : futures) {
            try {
                allBatches.addAll(future.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS));
            } catch (TimeoutException e) {
                futures.forEach(f -> f.cancel(true));
                throw new RuntimeException("Query timed out after " + QUERY_TIMEOUT_MS + "ms");
            } catch (Exception e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                throw new RuntimeException("Fragment execution failed: " + cause.getMessage(), cause);
            }
        }
        return allBatches;
    }

    private List<Partition> prunePartitions(Table table, Expr predicate) {
        String partCol = table.getPartitionColumn();
        Long ltBound = null;
        Long geBound = null;
        Long eqBound = null;

        extractBounds(predicate, partCol, new long[3], new boolean[3]);
        long[] bounds = new long[3];
        boolean[] set = new boolean[3];
        extractBoundsInner(predicate, partCol, bounds, set);
        if (set[0]) ltBound = bounds[0];
        if (set[1]) geBound = bounds[1];
        if (set[2]) eqBound = bounds[2];

        List<Partition> result = new ArrayList<>();
        for (Partition p : table.getPartitions()) {
            if (eqBound != null) {
                if (p.containsValue(eqBound)) {
                    result.add(p);
                }
                continue;
            }
            boolean include = true;
            if (ltBound != null && !p.isMaxValue()) {
                if (p.getUpperBound() instanceof LiteralExpr) {
                    try {
                        long pBound = Long.parseLong(((LiteralExpr) p.getUpperBound()).getValue());
                        if (geBound != null && pBound <= geBound) {
                            include = false;
                        }
                    } catch (NumberFormatException ignored) {}
                }
            }
            if (geBound != null && p.isMaxValue()) {
                include = true;
            }
            if (include) result.add(p);
        }
        return result.isEmpty() ? table.getPartitions() : result;
    }

    private void extractBounds(Expr expr, String col, long[] bounds, boolean[] set) {
        extractBoundsInner(expr, col, bounds, set);
    }

    private void extractBoundsInner(Expr expr, String partCol, long[] bounds, boolean[] set) {
        if (expr instanceof BinaryExpr) {
            BinaryExpr bin = (BinaryExpr) expr;
            if (bin.getOp() == BinaryExpr.Op.AND) {
                extractBoundsInner(bin.getLeft(), partCol, bounds, set);
                extractBoundsInner(bin.getRight(), partCol, bounds, set);
                return;
            }
            String colName = null;
            String litVal = null;
            boolean reversed = false;
            if (bin.getLeft() instanceof ColumnRef && bin.getRight() instanceof LiteralExpr) {
                colName = ((ColumnRef) bin.getLeft()).getColumnName();
                litVal = ((LiteralExpr) bin.getRight()).getValue();
            } else if (bin.getRight() instanceof ColumnRef && bin.getLeft() instanceof LiteralExpr) {
                colName = ((ColumnRef) bin.getRight()).getColumnName();
                litVal = ((LiteralExpr) bin.getLeft()).getValue();
                reversed = true;
            }
            if (colName == null || !colName.equalsIgnoreCase(partCol) || litVal == null) return;

            try {
                long val = Long.parseLong(litVal);
                BinaryExpr.Op op = reversed ? reverseOp(bin.getOp()) : bin.getOp();
                switch (op) {
                    case LT: bounds[0] = val; set[0] = true; break;
                    case LE: bounds[0] = val + 1; set[0] = true; break;
                    case GT: bounds[1] = val + 1; set[1] = true; break;
                    case GE: bounds[1] = val; set[1] = true; break;
                    case EQ: bounds[2] = val; set[2] = true; break;
                }
            } catch (NumberFormatException ignored) {}
        }
    }

    private BinaryExpr.Op reverseOp(BinaryExpr.Op op) {
        switch (op) {
            case LT: return BinaryExpr.Op.GT;
            case LE: return BinaryExpr.Op.GE;
            case GT: return BinaryExpr.Op.LT;
            case GE: return BinaryExpr.Op.LE;
            default: return op;
        }
    }

    private List<ColumnBatch> executeFilter(FilterNode node) {
        List<ColumnBatch> input = executePlan(node.getChild(0));
        TableSchema schema = node.getChild(0).getOutputSchema();
        List<ColumnBatch> result = new ArrayList<>();

        for (ColumnBatch batch : input) {
            ColumnBatch filtered = BatchFilter.filter(batch, node.getPredicate(), schema);
            if (filtered.getRowCount() > 0) {
                result.add(filtered);
            }
        }
        return result;
    }

    private List<ColumnBatch> executeProject(ProjectNode node) {
        List<ColumnBatch> input = executePlan(node.getChild(0));
        TableSchema inputSchema = node.getChild(0).getOutputSchema();
        TableSchema outputSchema = node.getOutputSchema();
        List<ColumnBatch> result = new ArrayList<>();

        boolean hasStar = false;
        for (ParsedStatement.SelectItem item : node.getProjections()) {
            if (item.isStar()) { hasStar = true; break; }
        }
        if (hasStar) return input;

        boolean allColumnRefs = true;
        for (ParsedStatement.SelectItem item : node.getProjections()) {
            if (!(item.getExpr() instanceof ColumnRef)) { allColumnRefs = false; break; }
        }

        for (ColumnBatch batch : input) {
            int rowCount = batch.getRowCount();
            ColumnVector[] columns = new ColumnVector[node.getProjections().size()];

            for (int c = 0; c < node.getProjections().size(); c++) {
                ParsedStatement.SelectItem item = node.getProjections().get(c);
                if (item.getExpr() instanceof ColumnRef) {
                    String colName = ((ColumnRef) item.getExpr()).getColumnName();
                    int idx = inputSchema.getColumnIndex(colName);
                    columns[c] = batch.getColumn(idx);
                } else {
                    columns[c] = ExprEvaluator.evaluate(item.getExpr(), batch, inputSchema);
                }
            }
            result.add(new ColumnBatch(outputSchema, columns, rowCount));
        }
        return result;
    }

    private List<ColumnBatch> executeAggregate(AggregateNode node) {
        PlanNode child = node.getChild(0);

        if (child instanceof ScanNode) {
            List<ColumnBatch> partials = executeDistributedAggregate(node, (ScanNode) child);
            if (partials != null) return partials;
        }

        List<ColumnBatch> input = executePlan(child);
        TableSchema inputSchema = child.getOutputSchema();
        ColumnBatch aggResult = AggregationExecutor.execute(
                input, node.getSelectItems(), node.getGroupByExprs(), inputSchema);
        return Collections.singletonList(aggResult);
    }

    private List<ColumnBatch> executeDistributedAggregate(AggregateNode aggNode, ScanNode scanNode) {
        List<ParsedStatement.SelectItem> selectItems = aggNode.getSelectItems();
        List<Expr> groupByExprs = aggNode.getGroupByExprs();

        List<PAggFunction> decomposedFns = new ArrayList<>();
        List<String> originalFuncNames = new ArrayList<>();

        for (ParsedStatement.SelectItem item : selectItems) {
            if (item.getExpr() instanceof FunctionCallExpr) {
                FunctionCallExpr fn = (FunctionCallExpr) item.getExpr();
                String funcName = fn.getFunctionName().toUpperCase();

                if ("AVG".equals(funcName)) {
                    PExpr argExpr = !fn.getArgs().isEmpty()
                            ? ExprSerializer.serialize(fn.getArgs().get(0)) : PExpr.getDefaultInstance();
                    decomposedFns.add(PAggFunction.newBuilder()
                            .setFunctionName("SUM").setArg(argExpr).build());
                    decomposedFns.add(PAggFunction.newBuilder()
                            .setFunctionName("COUNT").setArg(argExpr).build());
                    originalFuncNames.add("AVG");
                } else {
                    PAggFunction.Builder fb = PAggFunction.newBuilder()
                            .setFunctionName(funcName).setIsStar(fn.isStar());
                    if (!fn.isStar() && !fn.getArgs().isEmpty()) {
                        fb.setArg(ExprSerializer.serialize(fn.getArgs().get(0)));
                    }
                    decomposedFns.add(fb.build());
                    originalFuncNames.add(funcName);
                }
            } else if (item.getExpr() instanceof ColumnRef) {
                originalFuncNames.add("GROUP_BY");
            } else {
                return null;
            }
        }

        PAggregateInfo.Builder aggInfoBuilder = PAggregateInfo.newBuilder();
        if (groupByExprs != null) {
            for (Expr expr : groupByExprs) {
                aggInfoBuilder.addGroupByExprs(ExprSerializer.serialize(expr));
            }
        }
        for (PAggFunction fn : decomposedFns) {
            aggInfoBuilder.addAggFunctions(fn);
        }
        PAggregateInfo aggInfo = aggInfoBuilder.build();

        FragmentPlanner planner = new FragmentPlanner(catalog);
        FragmentPlanner.FragmentPlan fragmentPlan = planner.plan(aggNode);
        if (fragmentPlan == null || fragmentPlan.getFragments().size() < 2) {
            return executeDistributedAggregateLegacy(aggNode, scanNode, aggInfo,
                    selectItems, groupByExprs, originalFuncNames);
        }

        return executeViaExchange(fragmentPlan, scanNode, aggInfo,
                selectItems, groupByExprs, originalFuncNames);
    }

    private List<ColumnBatch> executeDistributedAggregateLegacy(
            AggregateNode aggNode, ScanNode scanNode, PAggregateInfo aggInfo,
            List<ParsedStatement.SelectItem> selectItems,
            List<Expr> groupByExprs, List<String> originalFuncNames) {
        Table table;
        try {
            table = catalog.getDatabase(scanNode.getDatabaseName()).getTable(scanNode.getTableName());
        } catch (Exception e) {
            throw new RuntimeException(e.getMessage(), e);
        }
        String queryId = UUID.randomUUID().toString();

        List<CompletableFuture<List<ColumnBatch>>> futures = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                Replica replica = tablet.selectReadReplica(catalog::getBackend);
                if (replica == null) continue;
                Backend backend = catalog.getBackend(replica.getBackendId());
                long tabletId = tablet.getTabletId();
                long version = partition.getVisibleVersion();

                futures.add(CompletableFuture.supplyAsync(() ->
                        beClient.executeFragment(
                                backend.getHost(), backend.getPort(), queryId,
                                tabletId, version,
                                scanNode.getRequiredColumns(), scanNode.getPredicate(),
                                -1, aggInfo),
                        fragmentPool));
            }
        }

        List<ColumnBatch> partialBatches = new ArrayList<>();
        for (CompletableFuture<List<ColumnBatch>> future : futures) {
            try {
                partialBatches.addAll(future.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS));
            } catch (TimeoutException e) {
                futures.forEach(f -> f.cancel(true));
                throw new RuntimeException("Query timed out after " + QUERY_TIMEOUT_MS + "ms");
            } catch (Exception e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                throw new RuntimeException("Fragment execution failed: " + cause.getMessage(), cause);
            }
        }

        ColumnBatch merged = AggregationExecutor.mergePartials(
                partialBatches, selectItems, groupByExprs, originalFuncNames,
                scanNode.getTableSchema());
        return Collections.singletonList(merged);
    }

    private List<ColumnBatch> executeViaExchange(
            FragmentPlanner.FragmentPlan fragmentPlan,
            ScanNode scanNode, PAggregateInfo aggInfo,
            List<ParsedStatement.SelectItem> selectItems,
            List<Expr> groupByExprs, List<String> originalFuncNames) {
        String queryId = UUID.randomUUID().toString();

        Fragment scanFrag = null;
        Fragment rootFrag = null;
        for (Fragment f : fragmentPlan.getFragments()) {
            if (f.getType() == Fragment.FragmentType.SCAN) scanFrag = f;
            if (f.getType() == Fragment.FragmentType.ROOT) rootFrag = f;
        }
        if (scanFrag == null || rootFrag == null) {
            throw new RuntimeException("Invalid fragment plan: missing SCAN or ROOT fragment");
        }
        final Fragment scanFragment = scanFrag;
        final Fragment rootFragment = rootFrag;

        FragmentInstance rootInstance = rootFragment.getInstances().get(0);
        int numScanInstances = scanFragment.getInstances().size();

        TableSchema aggOutputSchema = buildAggOutputSchema(aggInfo, scanNode);
        PTableSchema pAggOutputSchema = toProtoSchema(aggOutputSchema);

        List<PExchangeTarget> exchangeTargets = new ArrayList<>();
        exchangeTargets.add(PExchangeTarget.newBuilder()
                .setHost(rootInstance.getBackendHost())
                .setPort(rootInstance.getBackendPort())
                .setDestFragmentId(rootFragment.getFragmentId())
                .setExchangeType("GATHER")
                .build());

        CompletableFuture<List<ColumnBatch>> rootFuture = CompletableFuture.supplyAsync(() ->
                beClient.executeExchangeFragment(
                        rootInstance.getBackendHost(), rootInstance.getBackendPort(),
                        queryId, rootFragment.getFragmentId(), rootInstance.getInstanceId(),
                        null,
                        null, null,
                        null,
                        null,
                        numScanInstances,
                        pAggOutputSchema),
                fragmentPool);

        List<CompletableFuture<List<ColumnBatch>>> scanFutures = new ArrayList<>();
        for (FragmentInstance instance : scanFragment.getInstances()) {
            List<BeClient.FragmentScanRange> scanRanges = new ArrayList<>();
            for (FragmentInstance.TabletScanRange range : instance.getScanRanges()) {
                scanRanges.add(new BeClient.FragmentScanRange(
                        range.getTabletId(), range.getVersion()));
            }

            scanFutures.add(CompletableFuture.supplyAsync(() ->
                    beClient.executeExchangeFragment(
                            instance.getBackendHost(), instance.getBackendPort(),
                            queryId, scanFragment.getFragmentId(), instance.getInstanceId(),
                            scanRanges,
                            scanNode.getRequiredColumns(), scanNode.getPredicate(),
                            aggInfo,
                            exchangeTargets,
                            0,
                            pAggOutputSchema),
                    fragmentPool));
        }

        for (CompletableFuture<List<ColumnBatch>> future : scanFutures) {
            try {
                future.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                scanFutures.forEach(f -> f.cancel(true));
                rootFuture.cancel(true);
                throw new RuntimeException("Query timed out after " + QUERY_TIMEOUT_MS + "ms");
            } catch (Exception e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                throw new RuntimeException("Scan fragment failed: " + cause.getMessage(), cause);
            }
        }

        List<ColumnBatch> partialBatches;
        try {
            partialBatches = rootFuture.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            rootFuture.cancel(true);
            throw new RuntimeException("Query timed out after " + QUERY_TIMEOUT_MS + "ms");
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new RuntimeException("Root fragment failed: " + cause.getMessage(), cause);
        }

        ColumnBatch merged = AggregationExecutor.mergePartials(
                partialBatches, selectItems, groupByExprs, originalFuncNames,
                scanNode.getTableSchema());
        return Collections.singletonList(merged);
    }

    private TableSchema buildAggOutputSchema(PAggregateInfo aggInfo, ScanNode scanNode) {
        TableSchema scanSchema = scanNode.getTableSchema();
        TableSchema.Builder builder = TableSchema.builder();

        for (PExpr pExpr : aggInfo.getGroupByExprsList()) {
            Expr expr = ExprSerializer.deserialize(pExpr);
            if (expr instanceof ColumnRef) {
                String col = ((ColumnRef) expr).getColumnName();
                builder.addColumn(col, scanSchema.getColumn(col).getDataType());
            }
        }

        for (PAggFunction pFn : aggInfo.getAggFunctionsList()) {
            String funcName = pFn.getFunctionName().toUpperCase();
            String colName = null;
            if (pFn.hasArg() && pFn.getArg().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
                Expr arg = ExprSerializer.deserialize(pFn.getArg());
                if (arg instanceof ColumnRef) colName = ((ColumnRef) arg).getColumnName();
            }
            String name = funcName + "(" + (pFn.getIsStar() ? "*" : colName) + ")";
            DataType type = inferAggType(funcName, colName, pFn.getIsStar(), scanSchema);
            builder.addColumn(name, type);
        }

        return builder.build();
    }

    private DataType inferAggType(String funcName, String colName, boolean isStar,
                                   TableSchema schema) {
        switch (funcName) {
            case "COUNT":
                return DataType.BIGINT;
            case "SUM":
                if (colName != null && schema.hasColumn(colName)) {
                    DataType dt = schema.getColumn(colName).getDataType();
                    if (dt == DataType.INT) return DataType.BIGINT;
                    return dt;
                }
                return DataType.DOUBLE;
            case "MIN": case "MAX":
                if (colName != null && schema.hasColumn(colName)) {
                    return schema.getColumn(colName).getDataType();
                }
                return DataType.DOUBLE;
            default:
                return DataType.DOUBLE;
        }
    }

    private static PTableSchema toProtoSchema(TableSchema schema) {
        PTableSchema.Builder builder = PTableSchema.newBuilder();
        for (int i = 0; i < schema.getColumnCount(); i++) {
            io.github.xinfra.lab.adb.common.schema.ColumnDefinition col = schema.getColumn(i);
            builder.addColumns(PColumnDefinition.newBuilder()
                    .setName(col.getName())
                    .setDataType(toProtoDataType(col.getDataType()))
                    .setNullable(col.isNullable())
                    .setMaxLength(col.getMaxLength()));
        }
        return builder.build();
    }

    private static PDataType toProtoDataType(DataType dt) {
        switch (dt) {
            case BOOLEAN: return PDataType.P_BOOLEAN;
            case INT: return PDataType.P_INT;
            case BIGINT: return PDataType.P_BIGINT;
            case FLOAT: return PDataType.P_FLOAT;
            case DOUBLE: return PDataType.P_DOUBLE;
            case VARCHAR: return PDataType.P_VARCHAR;
            case DATE: return PDataType.P_DATE;
            case TIMESTAMP: return PDataType.P_TIMESTAMP;
            case DECIMAL: return PDataType.P_DECIMAL;
            default: throw new IllegalArgumentException("Unknown type: " + dt);
        }
    }

    private List<ColumnBatch> executeSort(SortNode node) {
        List<ColumnBatch> input = executePlan(node.getChild(0));
        TableSchema schema = node.getOutputSchema();

        List<Object[]> allRows = new ArrayList<>();
        for (ColumnBatch batch : input) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                Object[] row = new Object[schema.getColumnCount()];
                for (int c = 0; c < schema.getColumnCount(); c++) {
                    ColumnVector vec = batch.getColumn(c);
                    row[c] = vec.isNull(r) ? null : extractValue(vec, r);
                }
                allRows.add(row);
            }
        }

        allRows.sort((a, b) -> {
            for (ParsedStatement.OrderByElement element : node.getOrderByElements()) {
                int colIdx = resolveOrderByColumn(element.getExpr(), schema);
                if (colIdx < 0) continue;
                int cmp = compareValues(a[colIdx], b[colIdx]);
                if (!element.isAscending()) cmp = -cmp;
                if (cmp != 0) return cmp;
            }
            return 0;
        });

        return buildBatchesFromRows(allRows, schema);
    }

    private List<ColumnBatch> executeLimit(LimitNode node) {
        List<ColumnBatch> input = executePlan(node.getChild(0));
        TableSchema schema = node.getOutputSchema();

        List<Object[]> allRows = new ArrayList<>();
        for (ColumnBatch batch : input) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                Object[] row = new Object[schema.getColumnCount()];
                for (int c = 0; c < schema.getColumnCount(); c++) {
                    ColumnVector vec = batch.getColumn(c);
                    row[c] = vec.isNull(r) ? null : extractValue(vec, r);
                }
                allRows.add(row);
            }
        }

        int start = (int) Math.min(node.getOffset(), allRows.size());
        int end = (int) Math.min(start + node.getLimit(), allRows.size());
        List<Object[]> limited = allRows.subList(start, end);
        return buildBatchesFromRows(limited, schema);
    }

    private List<ColumnBatch> executeTopN(TopNNode node) {
        List<ColumnBatch> input = executePlan(node.getChild(0));
        TableSchema schema = node.getOutputSchema();
        int capacity = (int) (node.getLimit() + node.getOffset());

        java.util.PriorityQueue<Object[]> heap = new java.util.PriorityQueue<>(
                Math.max(1, capacity), (a, b) -> {
            for (ParsedStatement.OrderByElement element : node.getOrderByElements()) {
                int colIdx = resolveOrderByColumn(element.getExpr(), schema);
                if (colIdx < 0) continue;
                int cmp = compareValues(a[colIdx], b[colIdx]);
                if (!element.isAscending()) cmp = -cmp;
                if (cmp != 0) return cmp;
            }
            return 0;
        });

        for (ColumnBatch batch : input) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                Object[] row = new Object[schema.getColumnCount()];
                for (int c = 0; c < schema.getColumnCount(); c++) {
                    ColumnVector vec = batch.getColumn(c);
                    row[c] = vec.isNull(r) ? null : extractValue(vec, r);
                }
                if (heap.size() < capacity) {
                    heap.add(row);
                } else if (!heap.isEmpty()) {
                    Object[] worst = heap.peek();
                    boolean better = false;
                    for (ParsedStatement.OrderByElement element : node.getOrderByElements()) {
                        int colIdx = resolveOrderByColumn(element.getExpr(), schema);
                        if (colIdx < 0) continue;
                        int cmp = compareValues(row[colIdx], worst[colIdx]);
                        if (!element.isAscending()) cmp = -cmp;
                        if (cmp < 0) { better = true; break; }
                        if (cmp > 0) break;
                    }
                    if (better) {
                        heap.poll();
                        heap.add(row);
                    }
                }
            }
        }

        List<Object[]> sorted = new ArrayList<>(heap);
        sorted.sort((a, b) -> {
            for (ParsedStatement.OrderByElement element : node.getOrderByElements()) {
                int colIdx = resolveOrderByColumn(element.getExpr(), schema);
                if (colIdx < 0) continue;
                int cmp = compareValues(a[colIdx], b[colIdx]);
                if (!element.isAscending()) cmp = -cmp;
                if (cmp != 0) return cmp;
            }
            return 0;
        });

        int start = (int) Math.min(node.getOffset(), sorted.size());
        int end = sorted.size();
        return buildBatchesFromRows(sorted.subList(start, end), schema);
    }

    private List<ColumnBatch> executeJoin(JoinNode node) {
        if (node.isColocateJoin()) {
            List<ColumnBatch> result = executeColocateJoin(node);
            if (result != null) return result;
        }

        PlanNode leftPlan = node.getLeft();
        PlanNode rightPlan = node.getRight();

        ScanNode leftScan = findScanNode(leftPlan);
        if (leftScan != null) {
            List<ColumnBatch> result = executeBroadcastJoin(node, leftScan, leftPlan, rightPlan);
            if (result != null) return result;
        }

        return executeLocalJoin(node);
    }

    private List<ColumnBatch> executeColocateJoin(JoinNode node) {
        ScanNode leftScan = findScanNode(node.getLeft());
        ScanNode rightScan = findScanNode(node.getRight());
        if (leftScan == null || rightScan == null) return null;

        Table leftTable;
        Table rightTable;
        try {
            leftTable = catalog.getDatabase(leftScan.getDatabaseName()).getTable(leftScan.getTableName());
            rightTable = catalog.getDatabase(rightScan.getDatabaseName()).getTable(rightScan.getTableName());
        } catch (Exception e) {
            throw new RuntimeException(e.getMessage(), e);
        }

        int buckets = leftTable.getDistributionInfo().getBuckets();
        String queryId = UUID.randomUUID().toString();

        List<Tablet> leftTablets = leftTable.getAllTablets();
        List<Tablet> rightTablets = rightTable.getAllTablets();
        if (leftTablets.size() != rightTablets.size()) {
            return null;
        }

        Partition leftPartition = leftTable.getPartitions().get(0);
        Partition rightPartition = rightTable.getPartitions().get(0);

        List<CompletableFuture<List<ColumnBatch>>> futures = new ArrayList<>();
        for (int i = 0; i < leftTablets.size(); i++) {
            Tablet leftTablet = leftTablets.get(i);
            Tablet rightTablet = rightTablets.get(i);

            Replica leftReplica = leftTablet.selectReadReplica(catalog::getBackend);
            if (leftReplica == null) continue;
            Backend backend = catalog.getBackend(leftReplica.getBackendId());
            if (backend == null || !backend.isAlive()) continue;

            long leftTabletId = leftTablet.getTabletId();
            long leftVersion = leftPartition.getVisibleVersion();
            long rightTabletId = rightTablet.getTabletId();
            long rightVersion = rightPartition.getVisibleVersion();

            futures.add(CompletableFuture.supplyAsync(() -> {
                List<ColumnBatch> leftBatches = beClient.executeFragment(
                        backend.getHost(), backend.getPort(), queryId,
                        leftTabletId, leftVersion,
                        leftScan.getRequiredColumns(), leftScan.getPredicate(), -1);
                List<ColumnBatch> rightBatches = beClient.executeFragment(
                        backend.getHost(), backend.getPort(), queryId,
                        rightTabletId, rightVersion,
                        rightScan.getRequiredColumns(), rightScan.getPredicate(), -1);
                return localHashJoin(leftBatches, rightBatches, node);
            }, fragmentPool));
        }

        List<ColumnBatch> allBatches = new ArrayList<>();
        for (CompletableFuture<List<ColumnBatch>> future : futures) {
            try {
                allBatches.addAll(future.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS));
            } catch (TimeoutException e) {
                futures.forEach(f -> f.cancel(true));
                throw new RuntimeException("Query timed out after " + QUERY_TIMEOUT_MS + "ms");
            } catch (Exception e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                throw new RuntimeException("Colocate join failed: " + cause.getMessage(), cause);
            }
        }

        if (allBatches.isEmpty()) {
            node.computeOutputSchema();
            return buildBatchesFromRows(new ArrayList<>(), node.getOutputSchema());
        }
        return allBatches;
    }

    private List<ColumnBatch> localHashJoin(List<ColumnBatch> leftBatches,
                                             List<ColumnBatch> rightBatches,
                                             JoinNode node) {
        TableSchema leftSchema = node.getLeft().getOutputSchema();
        TableSchema rightSchema = node.getRight().getOutputSchema();
        node.computeOutputSchema();
        TableSchema outputSchema = node.getOutputSchema();

        String leftCol = null;
        String rightCol = null;
        if (node.getOnCondition() instanceof BinaryExpr) {
            BinaryExpr cond = (BinaryExpr) node.getOnCondition();
            if (cond.getLeft() instanceof ColumnRef && cond.getRight() instanceof ColumnRef) {
                String col1 = ((ColumnRef) cond.getLeft()).getColumnName();
                String col2 = ((ColumnRef) cond.getRight()).getColumnName();
                if (leftSchema.hasColumn(col1) && rightSchema.hasColumn(col2)) {
                    leftCol = col1;
                    rightCol = col2;
                } else if (leftSchema.hasColumn(col2) && rightSchema.hasColumn(col1)) {
                    leftCol = col2;
                    rightCol = col1;
                }
            }
        }

        Map<String, List<Object[]>> hashTable = new HashMap<>();
        for (ColumnBatch batch : rightBatches) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                String key = rightCol != null
                        ? getJoinKeyValue(batch, rightSchema, rightCol, r)
                        : String.valueOf(r);
                Object[] row = extractRow(batch, rightSchema, r);
                hashTable.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }
        }

        List<Object[]> resultRows = new ArrayList<>();
        int totalCols = leftSchema.getColumnCount() + rightSchema.getColumnCount();

        for (ColumnBatch batch : leftBatches) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                String key = leftCol != null
                        ? getJoinKeyValue(batch, leftSchema, leftCol, r)
                        : "";
                Object[] leftRow = extractRow(batch, leftSchema, r);

                List<Object[]> matches = hashTable.get(key);
                if (matches != null) {
                    for (Object[] rightRow : matches) {
                        Object[] combined = new Object[totalCols];
                        System.arraycopy(leftRow, 0, combined, 0, leftRow.length);
                        System.arraycopy(rightRow, 0, combined, leftRow.length, rightRow.length);
                        resultRows.add(combined);
                    }
                } else if (node.getJoinType() == JoinNode.JoinType.LEFT) {
                    Object[] combined = new Object[totalCols];
                    System.arraycopy(leftRow, 0, combined, 0, leftRow.length);
                    resultRows.add(combined);
                }
            }
        }

        return buildBatchesFromRows(resultRows, outputSchema);
    }

    private List<ColumnBatch> executeBroadcastJoin(JoinNode node, ScanNode leftScan,
                                                     PlanNode leftPlan, PlanNode rightPlan) {
        List<ColumnBatch> rightBatches = executePlan(rightPlan);
        if (rightBatches.isEmpty()) {
            if (node.getJoinType() == JoinNode.JoinType.LEFT) {
                return executePlan(leftPlan);
            }
            node.computeOutputSchema();
            return buildBatchesFromRows(new ArrayList<>(), node.getOutputSchema());
        }

        PBroadcastJoinInfo.Builder joinInfo = PBroadcastJoinInfo.newBuilder();
        for (ColumnBatch batch : rightBatches) {
            byte[] serialized = ColumnBatchSerializer.serialize(batch);
            joinInfo.addBroadcastData(PColumnBatchData.newBuilder()
                    .setData(com.google.protobuf.ByteString.copyFrom(serialized)));
        }
        if (node.getOnCondition() != null) {
            joinInfo.setJoinCondition(ExprSerializer.serialize(node.getOnCondition()));
        }
        joinInfo.setJoinType(node.getJoinType().name());

        Table table;
        try {
            table = catalog.getDatabase(leftScan.getDatabaseName()).getTable(leftScan.getTableName());
        } catch (Exception e) {
            throw new RuntimeException(e.getMessage(), e);
        }

        String queryId = UUID.randomUUID().toString();
        PBroadcastJoinInfo builtJoinInfo = joinInfo.build();

        List<CompletableFuture<List<ColumnBatch>>> futures = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            for (Tablet tablet : partition.getTablets()) {
                Replica replica = tablet.selectReadReplica(catalog::getBackend);
                if (replica == null) continue;
                Backend backend = catalog.getBackend(replica.getBackendId());
                long tabletId = tablet.getTabletId();
                long version = partition.getVisibleVersion();

                futures.add(CompletableFuture.supplyAsync(() ->
                        beClient.executeFragment(
                                backend.getHost(), backend.getPort(), queryId,
                                tabletId, version,
                                leftScan.getRequiredColumns(), leftScan.getPredicate(),
                                -1, null, builtJoinInfo),
                        fragmentPool));
            }
        }

        List<ColumnBatch> allBatches = new ArrayList<>();
        for (CompletableFuture<List<ColumnBatch>> future : futures) {
            try {
                allBatches.addAll(future.get(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS));
            } catch (TimeoutException e) {
                futures.forEach(f -> f.cancel(true));
                throw new RuntimeException("Query timed out after " + QUERY_TIMEOUT_MS + "ms");
            } catch (Exception e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                throw new RuntimeException("Fragment execution failed: " + cause.getMessage(), cause);
            }
        }

        if (!allBatches.isEmpty()) {
            node.computeOutputSchema();
            TableSchema joinOutputSchema = allBatches.get(0).getSchema();
            return allBatches;
        }
        node.computeOutputSchema();
        return buildBatchesFromRows(new ArrayList<>(), node.getOutputSchema());
    }

    private ScanNode findScanNode(PlanNode node) {
        if (node instanceof ScanNode) return (ScanNode) node;
        return null;
    }

    private List<ColumnBatch> executeLocalJoin(JoinNode node) {
        List<ColumnBatch> leftBatches = executePlan(node.getLeft());
        List<ColumnBatch> rightBatches = executePlan(node.getRight());
        TableSchema leftSchema = node.getLeft().getOutputSchema();
        TableSchema rightSchema = node.getRight().getOutputSchema();
        node.computeOutputSchema();
        TableSchema outputSchema = node.getOutputSchema();

        String leftCol = null;
        String rightCol = null;
        if (node.getOnCondition() instanceof BinaryExpr) {
            BinaryExpr cond = (BinaryExpr) node.getOnCondition();
            if (cond.getLeft() instanceof ColumnRef && cond.getRight() instanceof ColumnRef) {
                String col1 = ((ColumnRef) cond.getLeft()).getColumnName();
                String col2 = ((ColumnRef) cond.getRight()).getColumnName();
                if (leftSchema.hasColumn(col1) && rightSchema.hasColumn(col2)) {
                    leftCol = col1;
                    rightCol = col2;
                } else if (leftSchema.hasColumn(col2) && rightSchema.hasColumn(col1)) {
                    leftCol = col2;
                    rightCol = col1;
                }
            }
        }

        Map<String, List<Object[]>> hashTable = new HashMap<>();
        for (ColumnBatch batch : rightBatches) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                String key = rightCol != null
                        ? getJoinKeyValue(batch, rightSchema, rightCol, r)
                        : String.valueOf(r);
                Object[] row = extractRow(batch, rightSchema, r);
                hashTable.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }
        }

        List<Object[]> resultRows = new ArrayList<>();
        int totalCols = leftSchema.getColumnCount() + rightSchema.getColumnCount();

        for (ColumnBatch batch : leftBatches) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                String key = leftCol != null
                        ? getJoinKeyValue(batch, leftSchema, leftCol, r)
                        : "";
                Object[] leftRow = extractRow(batch, leftSchema, r);

                List<Object[]> matches = hashTable.get(key);
                if (matches != null) {
                    for (Object[] rightRow : matches) {
                        Object[] combined = new Object[totalCols];
                        System.arraycopy(leftRow, 0, combined, 0, leftRow.length);
                        System.arraycopy(rightRow, 0, combined, leftRow.length, rightRow.length);
                        resultRows.add(combined);
                    }
                } else if (node.getJoinType() == JoinNode.JoinType.LEFT) {
                    Object[] combined = new Object[totalCols];
                    System.arraycopy(leftRow, 0, combined, 0, leftRow.length);
                    resultRows.add(combined);
                }
            }
        }

        return buildBatchesFromRows(resultRows, outputSchema);
    }

    private List<ColumnBatch> executeUnion(UnionNode node) {
        List<ColumnBatch> result = new ArrayList<>();
        for (PlanNode child : node.getChildren()) {
            result.addAll(executePlan(child));
        }
        return result;
    }

    private QueryResult executeInsert(InsertNode node) {
        ParsedStatement.InsertStatement stmt = new ParsedStatement.InsertStatement(
                node.getDatabaseName(), node.getTableName(), node.getColumns(), node.getRows());
        return insertExecutor.execute(node.getDatabaseName(), stmt);
    }

    private String getJoinKeyValue(ColumnBatch batch, TableSchema schema, String colName, int row) {
        int idx = schema.getColumnIndex(colName);
        ColumnVector vec = batch.getColumn(idx);
        if (vec.isNull(row)) return "NULL";
        return String.valueOf(extractValue(vec, row));
    }

    private Object[] extractRow(ColumnBatch batch, TableSchema schema, int row) {
        Object[] values = new Object[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            ColumnVector vec = batch.getColumn(c);
            values[c] = vec.isNull(row) ? null : extractValue(vec, row);
        }
        return values;
    }

    private Object extractValue(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case BOOLEAN: return vec.getBoolean(row);
            case INT: case DATE: return vec.getInt(row);
            case BIGINT: case TIMESTAMP: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return vec.getString(row);
            default: return vec.getString(row);
        }
    }

    private int resolveOrderByColumn(Expr expr, TableSchema schema) {
        if (expr instanceof ColumnRef) {
            String name = ((ColumnRef) expr).getColumnName();
            if (schema.hasColumn(name)) return schema.getColumnIndex(name);
        }
        return -1;
    }

    @SuppressWarnings("unchecked")
    private int compareValues(Object a, Object b) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;
        if (a instanceof Comparable && b instanceof Comparable) {
            if (a.getClass() == b.getClass()) return ((Comparable) a).compareTo(b);
            return Double.compare(toDouble(a), toDouble(b));
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    }

    private double toDouble(Object v) {
        if (v instanceof Number) return ((Number) v).doubleValue();
        return Double.parseDouble(String.valueOf(v));
    }

    private List<ColumnBatch> buildBatchesFromRows(List<Object[]> rows, TableSchema schema) {
        if (rows.isEmpty()) {
            ColumnVector[] cols = new ColumnVector[schema.getColumnCount()];
            for (int i = 0; i < cols.length; i++) {
                cols[i] = VectorFactory.create(schema.getColumn(i).getDataType(), 0);
            }
            return Collections.singletonList(new ColumnBatch(schema, cols, 0));
        }

        ColumnVector[] columns = new ColumnVector[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            columns[c] = VectorFactory.create(schema.getColumn(c).getDataType(), rows.size());
        }

        for (Object[] row : rows) {
            for (int c = 0; c < schema.getColumnCount(); c++) {
                appendObject(columns[c], row[c], schema.getColumn(c).getDataType());
            }
        }

        return Collections.singletonList(new ColumnBatch(schema, columns, rows.size()));
    }

    private void appendObject(ColumnVector vec, Object value, DataType type) {
        if (value == null) { vec.appendNull(); return; }
        switch (type) {
            case BOOLEAN: vec.appendBoolean((Boolean) value); break;
            case INT: case DATE: vec.appendInt((Integer) value); break;
            case BIGINT: case TIMESTAMP: vec.appendLong((Long) value); break;
            case FLOAT: vec.appendFloat((Float) value); break;
            case DOUBLE: vec.appendDouble((Double) value); break;
            case VARCHAR: vec.appendString((String) value); break;
            default: vec.appendString(String.valueOf(value)); break;
        }
    }
}
