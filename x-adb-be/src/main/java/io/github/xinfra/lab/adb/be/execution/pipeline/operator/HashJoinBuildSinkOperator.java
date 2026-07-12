package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.SinkOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.SpillManager;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class HashJoinBuildSinkOperator implements SinkOperator {

    private static final Logger LOG = LoggerFactory.getLogger(HashJoinBuildSinkOperator.class);
    private static final int SPILL_THRESHOLD_ROWS = 100_000;
    private static final int NUM_SPILL_PARTITIONS = 32;

    private final String joinColumn;
    private final TableSchema buildSchema;
    private final Map<String, List<Object[]>> hashTable = new HashMap<>();
    private volatile boolean finished;

    private SpillManager spillManager;
    private final List<String> spilledBuildFiles = new ArrayList<>();
    private boolean spilled;
    private long totalRows;

    public HashJoinBuildSinkOperator(String joinColumn, TableSchema buildSchema) {
        this.joinColumn = joinColumn;
        this.buildSchema = buildSchema;
    }

    public void setSpillManager(SpillManager spillManager) {
        this.spillManager = spillManager;
    }

    @Override
    public void consume(ColumnBatch batch) {
        int colIdx = buildSchema.getColumnIndex(joinColumn);
        for (int r = 0; r < batch.getRowCount(); r++) {
            ColumnVector keyVec = batch.getColumn(colIdx);
            String key = keyVec.isNull(r) ? "NULL" : valueAsString(keyVec, r);
            Object[] row = extractRow(batch, r);
            hashTable.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            totalRows++;
        }

        if (spillManager != null && totalRows > SPILL_THRESHOLD_ROWS) {
            spillPartitions();
        }
    }

    @Override
    public void finishSink() {
        finished = true;
    }

    @Override
    public void close() {
    }

    public boolean isFinished() { return finished; }
    public boolean isSpilled() { return spilled; }
    public List<String> getSpilledBuildFiles() { return spilledBuildFiles; }
    public String getJoinColumn() { return joinColumn; }
    public Map<String, List<Object[]>> getHashTable() { return hashTable; }
    public TableSchema getBuildSchema() { return buildSchema; }

    private void spillPartitions() {
        if (hashTable.isEmpty()) return;

        Map<Integer, List<Map.Entry<String, List<Object[]>>>> partitions = new HashMap<>();
        for (Map.Entry<String, List<Object[]>> entry : hashTable.entrySet()) {
            int part = (entry.getKey().hashCode() & 0x7FFFFFFF) % NUM_SPILL_PARTITIONS;
            partitions.computeIfAbsent(part, k -> new ArrayList<>()).add(entry);
        }

        for (Map.Entry<Integer, List<Map.Entry<String, List<Object[]>>>> part : partitions.entrySet()) {
            if (part.getKey() == 0) continue;

            List<Map.Entry<String, List<Object[]>>> entries = part.getValue();
            if (entries.isEmpty()) continue;

            try {
                ColumnBatch batch = rowsToBatch(entries);
                String spillFile = spillManager.createSpillFile("hashjoin_build_p" + part.getKey());
                spillManager.spillBatches(spillFile, buildSchema, Collections.singletonList(batch));
                spilledBuildFiles.add(spillFile);

                for (Map.Entry<String, List<Object[]>> entry : entries) {
                    totalRows -= entry.getValue().size();
                    hashTable.remove(entry.getKey());
                }
                spilled = true;
            } catch (IOException e) {
                LOG.warn("Failed to spill join build partition {}: {}", part.getKey(), e.getMessage());
            }
        }
    }

    private ColumnBatch rowsToBatch(List<Map.Entry<String, List<Object[]>>> entries) {
        int colCount = buildSchema.getColumnCount();
        int rowCount = 0;
        for (Map.Entry<String, List<Object[]>> e : entries) rowCount += e.getValue().size();

        ColumnVector[] cols = new ColumnVector[colCount];
        for (int c = 0; c < colCount; c++) {
            cols[c] = VectorFactory.create(buildSchema.getColumn(c).getDataType(), rowCount);
        }

        for (Map.Entry<String, List<Object[]>> entry : entries) {
            for (Object[] row : entry.getValue()) {
                for (int c = 0; c < colCount; c++) {
                    appendObjectValue(cols[c], row[c], buildSchema.getColumn(c).getDataType());
                }
            }
        }
        return new ColumnBatch(buildSchema, cols, rowCount);
    }

    private void appendObjectValue(ColumnVector vec, Object value, DataType type) {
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

    private Object[] extractRow(ColumnBatch batch, int row) {
        Object[] values = new Object[buildSchema.getColumnCount()];
        for (int c = 0; c < buildSchema.getColumnCount(); c++) {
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

    static String valueAsString(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case INT: case DATE: return String.valueOf(vec.getInt(row));
            case BIGINT: case TIMESTAMP: return String.valueOf(vec.getLong(row));
            case FLOAT: return String.valueOf(vec.getFloat(row));
            case DOUBLE: return String.valueOf(vec.getDouble(row));
            case BOOLEAN: return String.valueOf(vec.getBoolean(row));
            case VARCHAR: return vec.getString(row);
            default: return "";
        }
    }
}
