package io.github.xinfra.lab.adb.be.grpc;

import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataReader;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataWriter;
import io.github.xinfra.lab.adb.be.storage.tablet.Rowset;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletMeta;
import io.github.xinfra.lab.adb.common.expr.BatchFilter;
import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.ExprEvaluator;
import io.github.xinfra.lab.adb.common.expr.ExprSerializer;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.protocol.MutationServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PAssignment;
import io.github.xinfra.lab.adb.protocol.PExpr;
import io.github.xinfra.lab.adb.protocol.PMutateTabletRequest;
import io.github.xinfra.lab.adb.protocol.PMutateTabletResponse;
import io.github.xinfra.lab.adb.protocol.PMutationType;
import io.github.xinfra.lab.adb.protocol.PStatus;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

public class MutationServiceImpl extends MutationServiceGrpc.MutationServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(MutationServiceImpl.class);

    private final TabletManager tabletManager;

    public MutationServiceImpl(TabletManager tabletManager) {
        this.tabletManager = tabletManager;
    }

    @Override
    public void mutateTablet(PMutateTabletRequest request, StreamObserver<PMutateTabletResponse> observer) {
        try {
            long tabletId = request.getTabletId();
            long txnId = request.getTxnId();
            long version = request.getVersion();

            TabletMeta meta = tabletManager.getTabletMeta(tabletId);
            TableSchema schema = meta.getSchema();

            Expr predicate = null;
            if (request.hasPredicate() && request.getPredicate().getExprCase() != PExpr.ExprCase.EXPR_NOT_SET) {
                predicate = ExprSerializer.deserialize(request.getPredicate());
            }

            List<Rowset> rowsets = tabletManager.getVisibleRowsets(tabletId, version);

            List<ColumnBatch> allBatches = new ArrayList<>();
            for (Rowset rowset : rowsets) {
                List<ColumnBatch> batches = ParquetDataReader.read(
                        rowset.getFilePath(), schema, null, null, -1);
                allBatches.addAll(batches);
            }

            long affectedRows;
            List<ColumnBatch> resultBatches;

            if (request.getMutationType() == PMutationType.P_DELETE) {
                resultBatches = new ArrayList<>();
                affectedRows = executeDelete(allBatches, predicate, schema, resultBatches);
            } else {
                List<Assignment> assignments = new ArrayList<>();
                for (PAssignment pa : request.getAssignmentsList()) {
                    assignments.add(new Assignment(
                            pa.getColumnName(),
                            ExprSerializer.deserialize(pa.getValue())));
                }
                resultBatches = new ArrayList<>();
                affectedRows = executeUpdate(allBatches, predicate, assignments, schema, resultBatches);
            }

            String filePath = tabletManager.getDataDir() + File.separator
                    + tabletId + File.separator + txnId + "_mut_" + UUID.randomUUID() + ".parquet";
            new File(filePath).getParentFile().mkdirs();

            if (!resultBatches.isEmpty()) {
                ParquetDataWriter.write(filePath, schema, resultBatches);
                tabletManager.commitMutation(tabletId, txnId, filePath, countRows(resultBatches));
            } else {
                ParquetDataWriter.write(filePath, schema, Collections.singletonList(emptyBatch(schema)));
                tabletManager.commitMutation(tabletId, txnId, filePath, 0);
            }

            observer.onNext(PMutateTabletResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                    .setAffectedRows(affectedRows)
                    .build());
        } catch (Exception e) {
            LOG.error("MutateTablet failed", e);
            observer.onNext(PMutateTabletResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(1).setMessage(e.getMessage()))
                    .build());
        }
        observer.onCompleted();
    }

    private long executeDelete(List<ColumnBatch> batches, Expr predicate,
                               TableSchema schema, List<ColumnBatch> result) {
        long deleted = 0;
        for (ColumnBatch batch : batches) {
            if (predicate == null) {
                deleted += batch.getRowCount();
                continue;
            }

            Expr invertedPredicate = new UnaryExpr(UnaryExpr.Op.NOT, predicate);
            ColumnBatch kept = BatchFilter.filter(batch, invertedPredicate, schema);
            deleted += batch.getRowCount() - kept.getRowCount();
            if (kept.getRowCount() > 0) {
                result.add(kept);
            }
        }
        return deleted;
    }

    private long executeUpdate(List<ColumnBatch> batches, Expr predicate,
                               List<Assignment> assignments, TableSchema schema,
                               List<ColumnBatch> result) {
        long updated = 0;
        for (ColumnBatch batch : batches) {
            boolean[] matched = evaluatePredicate(batch, predicate, schema);
            int matchCount = 0;
            for (boolean m : matched) if (m) matchCount++;
            updated += matchCount;

            if (matchCount == 0) {
                result.add(batch);
                continue;
            }

            int rowCount = batch.getRowCount();
            int colCount = schema.getColumnCount();
            ColumnVector[] newColumns = new ColumnVector[colCount];

            for (int c = 0; c < colCount; c++) {
                newColumns[c] = VectorFactory.create(schema.getColumn(c).getDataType(), rowCount);
            }

            for (int r = 0; r < rowCount; r++) {
                if (matched[r]) {
                    for (int c = 0; c < colCount; c++) {
                        String colName = schema.getColumn(c).getName();
                        Assignment assignment = findAssignment(assignments, colName);
                        if (assignment != null) {
                            applyAssignment(newColumns[c], assignment.value, schema.getColumn(c).getDataType());
                        } else {
                            copyValue(batch.getColumn(c), r, newColumns[c], schema.getColumn(c).getDataType());
                        }
                    }
                } else {
                    for (int c = 0; c < colCount; c++) {
                        copyValue(batch.getColumn(c), r, newColumns[c], schema.getColumn(c).getDataType());
                    }
                }
            }

            result.add(new ColumnBatch(schema, newColumns, rowCount));
        }
        return updated;
    }

    private boolean[] evaluatePredicate(ColumnBatch batch, Expr predicate, TableSchema schema) {
        int rowCount = batch.getRowCount();
        boolean[] result = new boolean[rowCount];
        if (predicate == null) {
            for (int i = 0; i < rowCount; i++) result[i] = true;
            return result;
        }

        ColumnVector predicateResult = ExprEvaluator.evaluate(predicate, batch, schema);
        for (int i = 0; i < rowCount; i++) {
            if (predicateResult.isNull(i)) {
                result[i] = false;
            } else {
                result[i] = predicateResult.getBoolean(i);
            }
        }
        return result;
    }

    private Assignment findAssignment(List<Assignment> assignments, String colName) {
        for (Assignment a : assignments) {
            if (a.columnName.equalsIgnoreCase(colName)) return a;
        }
        return null;
    }

    private void applyAssignment(ColumnVector vec, Expr valueExpr, DataType type) {
        if (valueExpr instanceof LiteralExpr) {
            LiteralExpr lit = (LiteralExpr) valueExpr;
            if (lit.isNull()) {
                vec.appendNull();
                return;
            }
            String value = lit.getValue();
            if (value.startsWith("'") && value.endsWith("'") && value.length() >= 2) {
                value = value.substring(1, value.length() - 1);
            }
            appendTypedValue(vec, type, value);
        } else {
            vec.appendNull();
        }
    }

    private void copyValue(ColumnVector src, int srcRow, ColumnVector dst, DataType type) {
        if (src.isNull(srcRow)) {
            dst.appendNull();
            return;
        }
        switch (type) {
            case BOOLEAN: dst.appendBoolean(src.getBoolean(srcRow)); break;
            case INT: case DATE: dst.appendInt(src.getInt(srcRow)); break;
            case BIGINT: case TIMESTAMP: dst.appendLong(src.getLong(srcRow)); break;
            case FLOAT: dst.appendFloat(src.getFloat(srcRow)); break;
            case DOUBLE: dst.appendDouble(src.getDouble(srcRow)); break;
            case VARCHAR: dst.appendString(src.getString(srcRow)); break;
            default: dst.appendString(src.getString(srcRow)); break;
        }
    }

    private void appendTypedValue(ColumnVector vec, DataType type, String value) {
        switch (type) {
            case BOOLEAN:
                vec.appendBoolean("1".equals(value) || "true".equalsIgnoreCase(value));
                break;
            case INT: case DATE:
                vec.appendInt(Integer.parseInt(value));
                break;
            case BIGINT: case TIMESTAMP:
                vec.appendLong(Long.parseLong(value));
                break;
            case FLOAT:
                vec.appendFloat(Float.parseFloat(value));
                break;
            case DOUBLE:
                vec.appendDouble(Double.parseDouble(value));
                break;
            case VARCHAR:
                vec.appendString(value);
                break;
            default:
                vec.appendString(value);
        }
    }

    private long countRows(List<ColumnBatch> batches) {
        long total = 0;
        for (ColumnBatch b : batches) total += b.getRowCount();
        return total;
    }

    private ColumnBatch emptyBatch(TableSchema schema) {
        ColumnVector[] cols = new ColumnVector[schema.getColumnCount()];
        for (int i = 0; i < cols.length; i++) {
            cols[i] = VectorFactory.create(schema.getColumn(i).getDataType(), 0);
        }
        return new ColumnBatch(schema, cols, 0);
    }

    private static class Assignment {
        final String columnName;
        final Expr value;

        Assignment(String columnName, Expr value) {
            this.columnName = columnName;
            this.value = value;
        }
    }
}
