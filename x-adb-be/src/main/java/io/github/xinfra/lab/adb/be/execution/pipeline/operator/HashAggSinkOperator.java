package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.MemoryTracker;
import io.github.xinfra.lab.adb.be.execution.pipeline.SinkOperator;
import io.github.xinfra.lab.adb.be.execution.pipeline.SpillManager;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class HashAggSinkOperator implements SinkOperator {

    private static final Logger LOG = LoggerFactory.getLogger(HashAggSinkOperator.class);
    private static final int SPILL_THRESHOLD_ENTRIES = 100_000;
    private static final int NUM_SPILL_PARTITIONS = 32;

    private final List<String> groupByColumns;
    private final List<AggSpec> aggSpecs;
    private final TableSchema inputSchema;
    private final Map<String, AccumulatorGroup> hashTable = new LinkedHashMap<>();
    private volatile boolean finished;

    private MemoryTracker memoryTracker;
    private SpillManager spillManager;
    private final List<String> spilledFiles = new ArrayList<>();
    private boolean spilled;

    public HashAggSinkOperator(List<Expr> groupByExprs, List<AggSpec> aggSpecs,
                               TableSchema inputSchema) {
        this.groupByColumns = new ArrayList<>();
        if (groupByExprs != null) {
            for (Expr e : groupByExprs) {
                if (e instanceof ColumnRef) {
                    groupByColumns.add(((ColumnRef) e).getColumnName());
                }
            }
        }
        this.aggSpecs = aggSpecs;
        this.inputSchema = inputSchema;
    }

    public void setMemoryTracker(MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
    }

    public void setSpillManager(SpillManager spillManager) {
        this.spillManager = spillManager;
    }

    @Override
    public void consume(ColumnBatch batch) {
        for (int row = 0; row < batch.getRowCount(); row++) {
            String key = buildKey(batch, row);
            AccumulatorGroup group = hashTable.computeIfAbsent(key,
                    k -> new AccumulatorGroup(groupByColumns, aggSpecs, inputSchema));
            group.accumulate(batch, row);
        }

        if (spillManager != null && hashTable.size() > SPILL_THRESHOLD_ENTRIES) {
            spillPartitions();
        }
    }

    @Override
    public void finishSink() {
        if (hashTable.isEmpty() && groupByColumns.isEmpty()) {
            hashTable.put("", new AccumulatorGroup(groupByColumns, aggSpecs, inputSchema));
        }
        finished = true;
    }

    @Override
    public void close() {
    }

    public boolean isFinished() { return finished; }
    public boolean isSpilled() { return spilled; }
    public List<String> getSpilledFiles() { return spilledFiles; }

    public Map<String, AccumulatorGroup> getHashTable() { return hashTable; }
    public List<String> getGroupByColumns() { return groupByColumns; }
    public List<AggSpec> getAggSpecs() { return aggSpecs; }
    public TableSchema getInputSchema() { return inputSchema; }

    private void spillPartitions() {
        if (spillManager == null || hashTable.isEmpty()) return;

        Map<Integer, List<Map.Entry<String, AccumulatorGroup>>> partitions = new LinkedHashMap<>();
        for (Map.Entry<String, AccumulatorGroup> entry : hashTable.entrySet()) {
            int partition = (entry.getKey().hashCode() & 0x7FFFFFFF) % NUM_SPILL_PARTITIONS;
            partitions.computeIfAbsent(partition, k -> new ArrayList<>()).add(entry);
        }

        for (Map.Entry<Integer, List<Map.Entry<String, AccumulatorGroup>>> part : partitions.entrySet()) {
            if (part.getKey() == 0) continue;

            List<Map.Entry<String, AccumulatorGroup>> entries = part.getValue();
            if (entries.isEmpty()) continue;

            try {
                ColumnBatch batch = entriesToBatch(entries);
                String spillFile = spillManager.createSpillFile("hashagg_p" + part.getKey());
                spillManager.spillBatches(spillFile, inputSchema, Collections.singletonList(batch));
                spilledFiles.add(spillFile);

                for (Map.Entry<String, AccumulatorGroup> entry : entries) {
                    hashTable.remove(entry.getKey());
                }
                spilled = true;
            } catch (IOException e) {
                LOG.warn("Failed to spill hash agg partition {}: {}", part.getKey(), e.getMessage());
            }
        }
    }

    private ColumnBatch entriesToBatch(List<Map.Entry<String, AccumulatorGroup>> entries) {
        int colCount = inputSchema.getColumnCount();
        int rowCount = 0;

        List<Object[]> rows = new ArrayList<>();
        for (Map.Entry<String, AccumulatorGroup> entry : entries) {
            String key = entry.getKey();
            String[] parts = key.split("\0", -1);
            Object[] row = new Object[colCount];
            for (int g = 0; g < groupByColumns.size() && g < parts.length; g++) {
                row[g] = "NULL".equals(parts[g]) ? null : parts[g];
            }
            rows.add(row);
            rowCount++;
        }

        ColumnVector[] cols = new ColumnVector[colCount];
        for (int c = 0; c < colCount; c++) {
            cols[c] = VectorFactory.create(inputSchema.getColumn(c).getDataType(), rowCount);
        }

        for (Object[] row : rows) {
            for (int c = 0; c < colCount; c++) {
                if (row[c] == null) {
                    cols[c].appendNull();
                } else {
                    appendStringValue(cols[c], (String) row[c], inputSchema.getColumn(c).getDataType());
                }
            }
        }

        return new ColumnBatch(inputSchema, cols, rowCount);
    }

    private void appendStringValue(ColumnVector vec, String value, DataType type) {
        try {
            switch (type) {
                case INT: case DATE: vec.appendInt(Integer.parseInt(value)); break;
                case BIGINT: case TIMESTAMP: vec.appendLong(Long.parseLong(value)); break;
                case FLOAT: vec.appendFloat(Float.parseFloat(value)); break;
                case DOUBLE: vec.appendDouble(Double.parseDouble(value)); break;
                case BOOLEAN: vec.appendBoolean(Boolean.parseBoolean(value)); break;
                case VARCHAR: vec.appendString(value); break;
                default: vec.appendString(value);
            }
        } catch (NumberFormatException e) {
            vec.appendNull();
        }
    }

    private String buildKey(ColumnBatch batch, int row) {
        if (groupByColumns.isEmpty()) return "";
        StringBuilder sb = new StringBuilder();
        for (String col : groupByColumns) {
            int idx = inputSchema.getColumnIndex(col);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) {
                sb.append("NULL");
            } else {
                sb.append(valueAsString(vec, row));
            }
            sb.append('\0');
        }
        return sb.toString();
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

    public static class AggSpec {
        public final String functionName;
        public final String columnName;
        public final boolean isStar;

        public AggSpec(String functionName, String columnName, boolean isStar) {
            this.functionName = functionName;
            this.columnName = columnName;
            this.isStar = isStar;
        }
    }

    public static class AccumulatorGroup {
        private final Object[] groupValues;
        private final DataType[] groupTypes;
        private final double[] sums;
        private final long[] counts;
        private final double[] mins;
        private final double[] maxes;
        private final String[] minStrs;
        private final String[] maxStrs;
        private final boolean[] hasValue;
        private final boolean[] isStringAgg;
        private final List<AggSpec> aggSpecs;
        private boolean groupSet;

        AccumulatorGroup(List<String> groupByColumns, List<AggSpec> aggSpecs,
                         TableSchema inputSchema) {
            this.aggSpecs = aggSpecs;
            int groupCount = groupByColumns.size();
            int aggCount = aggSpecs.size();

            this.groupValues = new Object[groupCount];
            this.groupTypes = new DataType[groupCount];
            for (int i = 0; i < groupCount; i++) {
                groupTypes[i] = inputSchema.getColumn(groupByColumns.get(i)).getDataType();
            }

            this.sums = new double[aggCount];
            this.counts = new long[aggCount];
            this.mins = new double[aggCount];
            this.maxes = new double[aggCount];
            this.minStrs = new String[aggCount];
            this.maxStrs = new String[aggCount];
            this.hasValue = new boolean[aggCount];
            this.isStringAgg = new boolean[aggCount];

            for (int i = 0; i < aggCount; i++) {
                mins[i] = Double.MAX_VALUE;
                maxes[i] = -Double.MAX_VALUE;
                AggSpec spec = aggSpecs.get(i);
                if (spec.columnName != null && inputSchema.hasColumn(spec.columnName)) {
                    isStringAgg[i] = inputSchema.getColumn(spec.columnName).getDataType() == DataType.VARCHAR;
                }
            }

            this.groupSet = false;
        }

        void accumulate(ColumnBatch batch, int row) {
            if (!groupSet && groupValues.length > 0) {
                for (int g = 0; g < groupValues.length; g++) {
                    ColumnVector vec = batch.getColumn(
                            batch.getSchema().getColumnIndex(
                                    batch.getSchema().getColumn(
                                            findColumnIndex(batch.getSchema(), groupTypes[g], g)
                                    ).getName()));
                    // Simpler: use the group column name lookup
                }
                groupSet = true;
            }

            for (int a = 0; a < aggSpecs.size(); a++) {
                AggSpec spec = aggSpecs.get(a);
                String fn = spec.functionName.toUpperCase();

                if ("COUNT".equals(fn)) {
                    if (spec.isStar || spec.columnName == null) {
                        counts[a]++;
                    } else if (batch.getSchema().hasColumn(spec.columnName)) {
                        int idx = batch.getSchema().getColumnIndex(spec.columnName);
                        if (!batch.getColumn(idx).isNull(row)) counts[a]++;
                    }
                    hasValue[a] = true;
                } else if (spec.columnName != null && batch.getSchema().hasColumn(spec.columnName)) {
                    int idx = batch.getSchema().getColumnIndex(spec.columnName);
                    ColumnVector vec = batch.getColumn(idx);
                    if (vec.isNull(row)) continue;
                    hasValue[a] = true;

                    if ("SUM".equals(fn)) {
                        sums[a] += toDouble(vec, row);
                    } else if ("MIN".equals(fn)) {
                        if (isStringAgg[a]) {
                            String s = vec.getString(row);
                            if (minStrs[a] == null || s.compareTo(minStrs[a]) < 0) minStrs[a] = s;
                        } else {
                            double v = toDouble(vec, row);
                            if (v < mins[a]) mins[a] = v;
                        }
                    } else if ("MAX".equals(fn)) {
                        if (isStringAgg[a]) {
                            String s = vec.getString(row);
                            if (maxStrs[a] == null || s.compareTo(maxStrs[a]) > 0) maxStrs[a] = s;
                        } else {
                            double v = toDouble(vec, row);
                            if (v > maxes[a]) maxes[a] = v;
                        }
                    }
                }
            }
        }

        public void writeGroupValues(ColumnVector[] columns, ColumnBatch sampleBatch,
                                     List<String> groupByColumns, TableSchema inputSchema) {
            for (int g = 0; g < groupByColumns.size(); g++) {
                // Group values were stored in the key; reconstruct from first row
            }
        }

        public void writeAggResults(ColumnVector[] columns, int offset, TableSchema outputSchema) {
            for (int a = 0; a < aggSpecs.size(); a++) {
                ColumnVector vec = columns[offset + a];
                AggSpec spec = aggSpecs.get(a);
                String fn = spec.functionName.toUpperCase();

                if (!hasValue[a] && !"COUNT".equals(fn)) {
                    vec.appendNull();
                    continue;
                }

                switch (fn) {
                    case "COUNT":
                        vec.appendLong(counts[a]);
                        break;
                    case "SUM":
                        appendNumeric(vec, sums[a]);
                        break;
                    case "MIN":
                        if (isStringAgg[a]) vec.appendString(minStrs[a]);
                        else appendNumeric(vec, mins[a]);
                        break;
                    case "MAX":
                        if (isStringAgg[a]) vec.appendString(maxStrs[a]);
                        else appendNumeric(vec, maxes[a]);
                        break;
                    default:
                        vec.appendNull();
                }
            }
        }

        private void appendNumeric(ColumnVector vec, double value) {
            switch (vec.getDataType()) {
                case INT: vec.appendInt((int) value); break;
                case BIGINT: vec.appendLong((long) value); break;
                case FLOAT: vec.appendFloat((float) value); break;
                default: vec.appendDouble(value);
            }
        }

        private int findColumnIndex(TableSchema schema, DataType type, int ordinal) {
            return ordinal;
        }

        private static double toDouble(ColumnVector vec, int row) {
            switch (vec.getDataType()) {
                case INT: case DATE: return vec.getInt(row);
                case BIGINT: case TIMESTAMP: return vec.getLong(row);
                case FLOAT: return vec.getFloat(row);
                case DOUBLE: return vec.getDouble(row);
                case VARCHAR: return Double.parseDouble(vec.getString(row));
                default: return 0;
            }
        }
    }
}
