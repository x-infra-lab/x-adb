package io.github.xinfra.lab.adb.be.execution.pipeline;

import io.github.xinfra.lab.adb.be.execution.pipeline.operator.ConcatSourceOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.ExchangeSinkOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.ExchangeSourceOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.HashAggSinkOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.HashAggSourceOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.HashJoinBuildSinkOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.HashJoinProbeSourceOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.OlapScanOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.operator.ResultCollector;
import io.github.xinfra.lab.adb.be.storage.tablet.Rowset;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletMeta;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.ExprSerializer;
import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.protocol.PAggFunction;
import io.github.xinfra.lab.adb.protocol.PAggregateInfo;
import io.github.xinfra.lab.adb.protocol.PBroadcastJoinInfo;
import io.github.xinfra.lab.adb.protocol.PColumnBatchData;
import io.github.xinfra.lab.adb.protocol.PColumnDefinition;
import io.github.xinfra.lab.adb.protocol.PExchangeTarget;
import io.github.xinfra.lab.adb.protocol.PExpr;
import io.github.xinfra.lab.adb.protocol.PFragmentRequest;
import io.github.xinfra.lab.adb.protocol.PTabletScanRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class PipelineBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineBuilder.class);

    private final TabletManager tabletManager;
    private final ExchangeBuffer exchangeBuffer;
    private int nextPipelineId;

    public PipelineBuilder(TabletManager tabletManager) {
        this(tabletManager, null);
    }

    public PipelineBuilder(TabletManager tabletManager, ExchangeBuffer exchangeBuffer) {
        this.tabletManager = tabletManager;
        this.exchangeBuffer = exchangeBuffer;
        this.nextPipelineId = 0;
    }

    public BuildResult build(PFragmentRequest request) {
        boolean isExchangeReceiver = request.getNumSenders() > 0
                && request.getScanRangesCount() == 0
                && request.getTabletId() == 0;

        if (isExchangeReceiver) {
            return buildExchangeReceiver(request);
        }

        SourceOperator scanOp = buildScanSource(request);

        List<String> requiredColumns = request.getRequiredColumnsList().isEmpty()
                ? null : new ArrayList<>(request.getRequiredColumnsList());
        TableSchema scanOutputSchema = resolveScanOutputSchema(request, requiredColumns);

        boolean hasAgg = request.hasAggregate()
                && request.getAggregate().getAggFunctionsCount() > 0;
        boolean hasJoin = request.hasBroadcastJoin()
                && request.getBroadcastJoin().getBroadcastDataCount() > 0;
        boolean hasExchangeTargets = request.getExchangeTargetsCount() > 0;

        if (!hasAgg && !hasJoin && !hasExchangeTargets) {
            return buildSimpleScan(scanOp);
        }

        if (hasAgg && !hasJoin) {
            if (hasExchangeTargets) {
                return buildScanWithAggAndExchange(scanOp, request);
            }
            return buildScanWithAgg(scanOp, request.getAggregate(), scanOutputSchema);
        }

        if (!hasAgg && hasJoin) {
            return buildScanWithJoin(scanOp, request.getBroadcastJoin(), scanOutputSchema);
        }

        return buildScanWithAggAndJoin(scanOp, request.getAggregate(),
                request.getBroadcastJoin(), scanOutputSchema);
    }

    private SourceOperator buildScanSource(PFragmentRequest request) {
        List<String> requiredColumns = request.getRequiredColumnsList().isEmpty()
                ? null : new ArrayList<>(request.getRequiredColumnsList());

        Expr predicate = null;
        if (request.hasPredicate()
                && request.getPredicate().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
            predicate = ExprSerializer.deserialize(request.getPredicate());
        }

        long limit = request.getLimit();

        if (request.getScanRangesCount() > 0) {
            List<SourceOperator> scanOps = new ArrayList<>();
            for (PTabletScanRange range : request.getScanRangesList()) {
                TabletMeta meta = getTabletMeta(range.getTabletId());
                List<Rowset> rowsets = tabletManager.getVisibleRowsets(
                        range.getTabletId(), range.getVersion());
                scanOps.add(new OlapScanOperator(meta, rowsets, requiredColumns, predicate, limit));
            }
            return scanOps.size() == 1 ? scanOps.get(0) : new ConcatSourceOperator(scanOps);
        }

        TabletMeta meta = getTabletMeta(request.getTabletId());
        List<Rowset> rowsets = tabletManager.getVisibleRowsets(
                request.getTabletId(), request.getVersion());
        return new OlapScanOperator(meta, rowsets, requiredColumns, predicate, limit);
    }

    private TableSchema resolveScanOutputSchema(PFragmentRequest request,
                                                 List<String> requiredColumns) {
        TabletMeta meta;
        if (request.getScanRangesCount() > 0) {
            meta = getTabletMeta(request.getScanRanges(0).getTabletId());
        } else {
            meta = getTabletMeta(request.getTabletId());
        }
        return (requiredColumns != null && !requiredColumns.isEmpty())
                ? meta.getSchema().project(requiredColumns) : meta.getSchema();
    }

    private TabletMeta getTabletMeta(long tabletId) {
        try {
            return tabletManager.getTabletMeta(tabletId);
        } catch (Exception e) {
            throw new RuntimeException("Failed to get tablet meta: " + e.getMessage(), e);
        }
    }

    private BuildResult buildSimpleScan(SourceOperator scanOp) {
        ResultCollector collector = new ResultCollector();
        Pipeline pipeline = new Pipeline(nextPipelineId++, scanOp,
                Collections.emptyList(), collector);
        return new BuildResult(Collections.singletonList(pipeline), collector);
    }

    private BuildResult buildScanWithAgg(SourceOperator scanOp,
                                          PAggregateInfo aggInfo,
                                          TableSchema scanSchema) {
        List<Expr> groupByExprs = new ArrayList<>();
        for (PExpr pExpr : aggInfo.getGroupByExprsList()) {
            groupByExprs.add(ExprSerializer.deserialize(pExpr));
        }

        List<HashAggSinkOperator.AggSpec> aggSpecs = new ArrayList<>();
        for (PAggFunction pFn : aggInfo.getAggFunctionsList()) {
            String colName = null;
            if (pFn.hasArg() && pFn.getArg().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
                Expr arg = ExprSerializer.deserialize(pFn.getArg());
                if (arg instanceof ColumnRef) colName = ((ColumnRef) arg).getColumnName();
            }
            aggSpecs.add(new HashAggSinkOperator.AggSpec(
                    pFn.getFunctionName(), colName, pFn.getIsStar()));
        }

        HashAggSinkOperator aggSink = new HashAggSinkOperator(groupByExprs, aggSpecs, scanSchema);

        Pipeline scanPipeline = new Pipeline(nextPipelineId++, scanOp,
                Collections.emptyList(), aggSink);

        TableSchema aggOutputSchema = buildAggOutputSchema(groupByExprs, aggSpecs, scanSchema);
        HashAggSourceOperator aggSource = new HashAggSourceOperator(aggSink, aggOutputSchema);
        ResultCollector collector = new ResultCollector();
        Pipeline aggPipeline = new Pipeline(nextPipelineId++, aggSource,
                Collections.emptyList(), collector);
        aggPipeline.addDependency(scanPipeline);

        List<Pipeline> pipelines = new ArrayList<>();
        pipelines.add(scanPipeline);
        pipelines.add(aggPipeline);
        return new BuildResult(pipelines, collector);
    }

    private BuildResult buildScanWithAggAndExchange(SourceOperator scanOp,
                                                      PFragmentRequest request) {
        PAggregateInfo aggInfo = request.getAggregate();
        List<String> requiredColumns = request.getRequiredColumnsList().isEmpty()
                ? null : new ArrayList<>(request.getRequiredColumnsList());
        TableSchema scanSchema = resolveScanOutputSchema(request, requiredColumns);

        List<Expr> groupByExprs = new ArrayList<>();
        for (PExpr pExpr : aggInfo.getGroupByExprsList()) {
            groupByExprs.add(ExprSerializer.deserialize(pExpr));
        }

        List<HashAggSinkOperator.AggSpec> aggSpecs = new ArrayList<>();
        for (PAggFunction pFn : aggInfo.getAggFunctionsList()) {
            String colName = null;
            if (pFn.hasArg() && pFn.getArg().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
                Expr arg = ExprSerializer.deserialize(pFn.getArg());
                if (arg instanceof ColumnRef) colName = ((ColumnRef) arg).getColumnName();
            }
            aggSpecs.add(new HashAggSinkOperator.AggSpec(
                    pFn.getFunctionName(), colName, pFn.getIsStar()));
        }

        HashAggSinkOperator aggSink = new HashAggSinkOperator(groupByExprs, aggSpecs, scanSchema);
        Pipeline scanPipeline = new Pipeline(nextPipelineId++, scanOp,
                Collections.emptyList(), aggSink);

        TableSchema aggOutputSchema = buildAggOutputSchema(groupByExprs, aggSpecs, scanSchema);
        HashAggSourceOperator aggSource = new HashAggSourceOperator(aggSink, aggOutputSchema);

        List<ExchangeSinkOperator.ExchangeTarget> targets = new ArrayList<>();
        String exchangeType = "GATHER";
        String partitionColumn = null;
        for (PExchangeTarget pt : request.getExchangeTargetsList()) {
            targets.add(new ExchangeSinkOperator.ExchangeTarget(
                    pt.getHost(), pt.getPort(), pt.getDestFragmentId()));
            exchangeType = pt.getExchangeType();
            partitionColumn = pt.getPartitionColumn();
        }

        ExchangeSinkOperator exchangeSink = new ExchangeSinkOperator(
                request.getQueryId(), request.getFragmentId(), request.getInstanceId(),
                targets, ExchangeSinkOperator.ExchangeType.valueOf(exchangeType),
                partitionColumn, aggOutputSchema);

        Pipeline aggPipeline = new Pipeline(nextPipelineId++, aggSource,
                Collections.emptyList(), exchangeSink);
        aggPipeline.addDependency(scanPipeline);

        List<Pipeline> pipelines = new ArrayList<>();
        pipelines.add(scanPipeline);
        pipelines.add(aggPipeline);

        ResultCollector collector = new ResultCollector();
        return new BuildResult(pipelines, collector);
    }

    private BuildResult buildExchangeReceiver(PFragmentRequest request) {
        if (exchangeBuffer == null) {
            throw new RuntimeException("ExchangeBuffer not available for exchange receiver");
        }

        int numSenders = request.getNumSenders();
        String queryId = request.getQueryId();
        int fragmentId = request.getFragmentId();

        exchangeBuffer.registerReceiver(queryId, fragmentId, numSenders);

        ExchangeSourceOperator exchangeSource = new ExchangeSourceOperator(
                exchangeBuffer, queryId, fragmentId);

        boolean hasAgg = request.hasAggregate()
                && request.getAggregate().getAggFunctionsCount() > 0;

        if (hasAgg) {
            TableSchema inputSchema = fromProtoSchema(request.getOutputSchema());
            return buildExchangeWithAgg(exchangeSource, request.getAggregate(), inputSchema);
        }

        ResultCollector collector = new ResultCollector();
        Pipeline pipeline = new Pipeline(nextPipelineId++, exchangeSource,
                Collections.emptyList(), collector);
        return new BuildResult(Collections.singletonList(pipeline), collector);
    }

    private BuildResult buildExchangeWithAgg(ExchangeSourceOperator exchangeSource,
                                               PAggregateInfo aggInfo,
                                               TableSchema inputSchema) {
        List<Expr> groupByExprs = new ArrayList<>();
        for (PExpr pExpr : aggInfo.getGroupByExprsList()) {
            groupByExprs.add(ExprSerializer.deserialize(pExpr));
        }

        List<HashAggSinkOperator.AggSpec> aggSpecs = new ArrayList<>();
        for (PAggFunction pFn : aggInfo.getAggFunctionsList()) {
            String colName = null;
            if (pFn.hasArg() && pFn.getArg().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
                Expr arg = ExprSerializer.deserialize(pFn.getArg());
                if (arg instanceof ColumnRef) colName = ((ColumnRef) arg).getColumnName();
            }
            aggSpecs.add(new HashAggSinkOperator.AggSpec(
                    pFn.getFunctionName(), colName, pFn.getIsStar()));
        }

        HashAggSinkOperator aggSink = new HashAggSinkOperator(groupByExprs, aggSpecs, inputSchema);
        Pipeline receivePipeline = new Pipeline(nextPipelineId++, exchangeSource,
                Collections.emptyList(), aggSink);

        TableSchema aggOutputSchema = buildAggOutputSchema(groupByExprs, aggSpecs, inputSchema);
        HashAggSourceOperator aggSource = new HashAggSourceOperator(aggSink, aggOutputSchema);
        ResultCollector collector = new ResultCollector();
        Pipeline aggPipeline = new Pipeline(nextPipelineId++, aggSource,
                Collections.emptyList(), collector);
        aggPipeline.addDependency(receivePipeline);

        List<Pipeline> pipelines = new ArrayList<>();
        pipelines.add(receivePipeline);
        pipelines.add(aggPipeline);
        return new BuildResult(pipelines, collector);
    }

    private BuildResult buildScanWithJoin(SourceOperator scanOp,
                                           PBroadcastJoinInfo joinInfo,
                                           TableSchema leftSchema) {
        List<ColumnBatch> rightBatches = new ArrayList<>();
        for (PColumnBatchData batchData : joinInfo.getBroadcastDataList()) {
            rightBatches.add(ColumnBatchSerializer.deserialize(
                    batchData.getData().toByteArray()));
        }
        if (rightBatches.isEmpty()) {
            return buildSimpleScan(scanOp);
        }

        TableSchema rightSchema = rightBatches.get(0).getSchema();

        String leftCol = null;
        String rightCol = null;
        if (joinInfo.hasJoinCondition()
                && joinInfo.getJoinCondition().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
            Expr cond = ExprSerializer.deserialize(joinInfo.getJoinCondition());
            if (cond instanceof io.github.xinfra.lab.adb.common.expr.BinaryExpr) {
                io.github.xinfra.lab.adb.common.expr.BinaryExpr bin =
                        (io.github.xinfra.lab.adb.common.expr.BinaryExpr) cond;
                if (bin.getLeft() instanceof ColumnRef && bin.getRight() instanceof ColumnRef) {
                    String c1 = ((ColumnRef) bin.getLeft()).getColumnName();
                    String c2 = ((ColumnRef) bin.getRight()).getColumnName();
                    if (leftSchema.hasColumn(c1) && rightSchema.hasColumn(c2)) {
                        leftCol = c1; rightCol = c2;
                    } else if (leftSchema.hasColumn(c2) && rightSchema.hasColumn(c1)) {
                        leftCol = c2; rightCol = c1;
                    }
                }
            }
        }

        if (leftCol == null || rightCol == null) {
            return buildSimpleScan(scanOp);
        }

        boolean isLeft = "LEFT".equalsIgnoreCase(joinInfo.getJoinType());

        HashJoinBuildSinkOperator buildSink = new HashJoinBuildSinkOperator(rightCol, rightSchema);

        SourceOperator rightSource = new ListSourceOperator(rightBatches);
        Pipeline buildPipeline = new Pipeline(nextPipelineId++, rightSource,
                Collections.emptyList(), buildSink);

        TableSchema joinOutputSchema = buildJoinOutputSchema(leftSchema, rightSchema);
        HashJoinProbeSourceOperator probeSource = new HashJoinProbeSourceOperator(
                scanOp, buildSink, leftCol, joinOutputSchema, isLeft);
        ResultCollector collector = new ResultCollector();
        Pipeline probePipeline = new Pipeline(nextPipelineId++, probeSource,
                Collections.emptyList(), collector);
        probePipeline.addDependency(buildPipeline);

        List<Pipeline> pipelines = new ArrayList<>();
        pipelines.add(buildPipeline);
        pipelines.add(probePipeline);
        return new BuildResult(pipelines, collector);
    }

    private BuildResult buildScanWithAggAndJoin(SourceOperator scanOp,
                                                  PAggregateInfo aggInfo,
                                                  PBroadcastJoinInfo joinInfo,
                                                  TableSchema scanSchema) {
        BuildResult joinResult = buildScanWithJoin(scanOp, joinInfo, scanSchema);
        return joinResult;
    }

    private TableSchema buildAggOutputSchema(List<Expr> groupByExprs,
                                              List<HashAggSinkOperator.AggSpec> aggSpecs,
                                              TableSchema inputSchema) {
        TableSchema.Builder builder = TableSchema.builder();
        for (Expr expr : groupByExprs) {
            if (expr instanceof ColumnRef) {
                String col = ((ColumnRef) expr).getColumnName();
                builder.addColumn(col, inputSchema.getColumn(col).getDataType());
            }
        }
        for (HashAggSinkOperator.AggSpec spec : aggSpecs) {
            String name = spec.functionName + "(" + (spec.isStar ? "*" : spec.columnName) + ")";
            DataType type = inferAggType(spec, inputSchema);
            builder.addColumn(name, type);
        }
        return builder.build();
    }

    private DataType inferAggType(HashAggSinkOperator.AggSpec spec, TableSchema schema) {
        switch (spec.functionName.toUpperCase()) {
            case "COUNT":
                return DataType.BIGINT;
            case "SUM":
                if (spec.columnName != null && schema.hasColumn(spec.columnName)) {
                    DataType dt = schema.getColumn(spec.columnName).getDataType();
                    if (dt == DataType.INT) return DataType.BIGINT;
                    return dt;
                }
                return DataType.DOUBLE;
            case "MIN":
            case "MAX":
                if (spec.columnName != null && schema.hasColumn(spec.columnName)) {
                    return schema.getColumn(spec.columnName).getDataType();
                }
                return DataType.DOUBLE;
            default:
                return DataType.DOUBLE;
        }
    }

    private TableSchema buildJoinOutputSchema(TableSchema leftSchema, TableSchema rightSchema) {
        TableSchema.Builder builder = TableSchema.builder();
        for (int i = 0; i < leftSchema.getColumnCount(); i++) {
            builder.addColumn(leftSchema.getColumn(i));
        }
        for (int i = 0; i < rightSchema.getColumnCount(); i++) {
            builder.addColumn(rightSchema.getColumn(i));
        }
        return builder.build();
    }

    private TableSchema fromProtoSchema(io.github.xinfra.lab.adb.protocol.PTableSchema pSchema) {
        TableSchema.Builder builder = TableSchema.builder();
        for (PColumnDefinition pCol : pSchema.getColumnsList()) {
            DataType dt;
            switch (pCol.getDataType()) {
                case P_BOOLEAN: dt = DataType.BOOLEAN; break;
                case P_INT: dt = DataType.INT; break;
                case P_BIGINT: dt = DataType.BIGINT; break;
                case P_FLOAT: dt = DataType.FLOAT; break;
                case P_DOUBLE: dt = DataType.DOUBLE; break;
                case P_VARCHAR: dt = DataType.VARCHAR; break;
                case P_DATE: dt = DataType.DATE; break;
                case P_TIMESTAMP: dt = DataType.TIMESTAMP; break;
                case P_DECIMAL: dt = DataType.DECIMAL; break;
                default: dt = DataType.VARCHAR; break;
            }
            builder.addColumn(new ColumnDefinition(pCol.getName(), dt, pCol.getNullable(), null, pCol.getMaxLength()));
        }
        return builder.build();
    }

    public static class BuildResult {
        private final List<Pipeline> pipelines;
        private final ResultCollector collector;

        BuildResult(List<Pipeline> pipelines, ResultCollector collector) {
            this.pipelines = pipelines;
            this.collector = collector;
        }

        public List<Pipeline> getPipelines() { return pipelines; }
        public ResultCollector getCollector() { return collector; }
    }

    private static class ListSourceOperator implements SourceOperator {
        private final List<ColumnBatch> batches;
        private int index;

        ListSourceOperator(List<ColumnBatch> batches) {
            this.batches = batches;
            this.index = 0;
        }

        @Override
        public boolean hasNext() { return index < batches.size(); }

        @Override
        public ColumnBatch getNext() {
            if (!hasNext()) return null;
            return batches.get(index++);
        }

        @Override
        public void close() {}
    }
}
