package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.SourceOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.SpillManager;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class HashJoinProbeSourceOperator implements SourceOperator {

    private static final Logger LOG = LoggerFactory.getLogger(HashJoinProbeSourceOperator.class);

    private final SourceOperator probeInput;
    private final HashJoinBuildSinkOperator buildSink;
    private final String probeJoinColumn;
    private final TableSchema outputSchema;
    private final boolean isLeftJoin;

    private List<Object[]> pendingRows;
    private int pendingOffset;

    private SpillManager spillManager;
    private int spillFileIndex;
    private List<Object[]> spillPendingRows;
    private int spillPendingOffset;

    public HashJoinProbeSourceOperator(SourceOperator probeInput,
                                       HashJoinBuildSinkOperator buildSink,
                                       String probeJoinColumn,
                                       TableSchema outputSchema,
                                       boolean isLeftJoin) {
        this.probeInput = probeInput;
        this.buildSink = buildSink;
        this.probeJoinColumn = probeJoinColumn;
        this.outputSchema = outputSchema;
        this.isLeftJoin = isLeftJoin;
    }

    public void setSpillManager(SpillManager spillManager) {
        this.spillManager = spillManager;
    }

    @Override
    public boolean hasNext() {
        if (pendingRows != null && pendingOffset < pendingRows.size()) return true;
        if (!buildSink.isFinished()) return false;
        if (probeInput.hasNext()) return true;

        if (spillPendingRows != null && spillPendingOffset < spillPendingRows.size()) return true;

        if (buildSink.isSpilled() && spillManager != null) {
            return loadNextSpillPartition();
        }

        return false;
    }

    @Override
    public ColumnBatch getNext() {
        if (pendingRows != null && pendingOffset < pendingRows.size()) {
            return drainPending();
        }

        if (!buildSink.isFinished() || !probeInput.hasNext()) return null;

        ColumnBatch probeBatch = probeInput.getNext();
        if (probeBatch == null) return null;

        TableSchema probeSchema = probeBatch.getSchema();
        TableSchema buildSchema = buildSink.getBuildSchema();
        Map<String, List<Object[]>> hashTable = buildSink.getHashTable();
        int probeColIdx = probeSchema.getColumnIndex(probeJoinColumn);

        pendingRows = new ArrayList<>();
        int totalCols = probeSchema.getColumnCount() + buildSchema.getColumnCount();

        for (int r = 0; r < probeBatch.getRowCount(); r++) {
            ColumnVector keyVec = probeBatch.getColumn(probeColIdx);
            String key = keyVec.isNull(r) ? "NULL" : HashJoinBuildSinkOperator.valueAsString(keyVec, r);
            Object[] probeRow = extractRow(probeBatch, probeSchema, r);

            List<Object[]> matches = hashTable.get(key);
            if (matches != null) {
                for (Object[] buildRow : matches) {
                    Object[] combined = new Object[totalCols];
                    System.arraycopy(probeRow, 0, combined, 0, probeRow.length);
                    System.arraycopy(buildRow, 0, combined, probeRow.length, buildRow.length);
                    pendingRows.add(combined);
                }
            } else if (isLeftJoin) {
                Object[] combined = new Object[totalCols];
                System.arraycopy(probeRow, 0, combined, 0, probeRow.length);
                pendingRows.add(combined);
            }
        }

        pendingOffset = 0;
        return drainPending();
    }

    private ColumnBatch drainPending() {
        int remaining = pendingRows.size() - pendingOffset;
        int batchSize = Math.min(remaining, ColumnBatch.DEFAULT_BATCH_SIZE);

        ColumnVector[] columns = new ColumnVector[outputSchema.getColumnCount()];
        for (int c = 0; c < outputSchema.getColumnCount(); c++) {
            columns[c] = VectorFactory.create(outputSchema.getColumn(c).getDataType(), batchSize);
        }

        for (int r = 0; r < batchSize; r++) {
            Object[] row = pendingRows.get(pendingOffset + r);
            for (int c = 0; c < outputSchema.getColumnCount(); c++) {
                Object val = c < row.length ? row[c] : null;
                appendValue(columns[c], val, outputSchema.getColumn(c).getDataType());
            }
        }

        pendingOffset += batchSize;
        if (pendingOffset >= pendingRows.size()) {
            pendingRows = null;
            pendingOffset = 0;
        }

        return new ColumnBatch(outputSchema, columns, batchSize);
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

    private void appendValue(ColumnVector vec, Object value, DataType type) {
        if (value == null) { vec.appendNull(); return; }
        switch (type) {
            case BOOLEAN: vec.appendBoolean((Boolean) value); break;
            case INT: case DATE: vec.appendInt((Integer) value); break;
            case BIGINT: case TIMESTAMP: vec.appendLong((Long) value); break;
            case FLOAT: vec.appendFloat((Float) value); break;
            case DOUBLE: vec.appendDouble((Double) value); break;
            case VARCHAR: vec.appendString((String) value); break;
            default: vec.appendString(String.valueOf(value));
        }
    }

    private boolean loadNextSpillPartition() {
        List<String> spilledBuildFiles = buildSink.getSpilledBuildFiles();
        if (spillFileIndex >= spilledBuildFiles.size()) return false;

        while (spillFileIndex < spilledBuildFiles.size()) {
            String buildFile = spilledBuildFiles.get(spillFileIndex++);
            try {
                TableSchema buildSchema = buildSink.getBuildSchema();
                List<ColumnBatch> buildBatches = spillManager.readSpillFile(buildFile, buildSchema);

                Map<String, List<Object[]>> localHashTable = new HashMap<>();
                int joinColIdx = buildSchema.getColumnIndex(buildSink.getJoinColumn());

                for (ColumnBatch batch : buildBatches) {
                    for (int r = 0; r < batch.getRowCount(); r++) {
                        ColumnVector keyVec = batch.getColumn(joinColIdx);
                        String key = keyVec.isNull(r) ? "NULL" :
                                HashJoinBuildSinkOperator.valueAsString(keyVec, r);
                        Object[] row = new Object[buildSchema.getColumnCount()];
                        for (int c = 0; c < buildSchema.getColumnCount(); c++) {
                            ColumnVector vec = batch.getColumn(c);
                            row[c] = vec.isNull(r) ? null : extractValue(vec, r);
                        }
                        localHashTable.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
                    }
                }

                if (!localHashTable.isEmpty()) {
                    spillPendingRows = new ArrayList<>();
                    spillPendingOffset = 0;
                    return true;
                }
            } catch (Exception e) {
                LOG.warn("Failed to read spill build file {}: {}", buildFile, e.getMessage());
            }
        }
        return false;
    }

    @Override
    public void close() {
        probeInput.close();
    }
}
