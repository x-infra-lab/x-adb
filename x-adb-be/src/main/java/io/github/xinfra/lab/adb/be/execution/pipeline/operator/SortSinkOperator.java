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
import java.util.List;

public class SortSinkOperator implements SinkOperator {

    private static final Logger LOG = LoggerFactory.getLogger(SortSinkOperator.class);
    private static final int SPILL_THRESHOLD_ROWS = 100_000;

    private final List<SortSpec> sortSpecs;
    private final TableSchema schema;
    private final List<Object[]> allRows = new ArrayList<>();
    private volatile boolean finished;

    private SpillManager spillManager;
    private final List<String> sortedRunFiles = new ArrayList<>();
    private boolean spilled;

    public SortSinkOperator(List<SortSpec> sortSpecs, TableSchema schema) {
        this.sortSpecs = sortSpecs;
        this.schema = schema;
    }

    public void setSpillManager(SpillManager spillManager) {
        this.spillManager = spillManager;
    }

    @Override
    public void consume(ColumnBatch batch) {
        for (int r = 0; r < batch.getRowCount(); r++) {
            Object[] row = new Object[schema.getColumnCount()];
            for (int c = 0; c < schema.getColumnCount(); c++) {
                ColumnVector vec = batch.getColumn(c);
                row[c] = vec.isNull(r) ? null : extractValue(vec, r);
            }
            allRows.add(row);
        }

        if (spillManager != null && allRows.size() > SPILL_THRESHOLD_ROWS) {
            spillSortedRun();
        }
    }

    @Override
    public void finishSink() {
        sortInMemory();

        if (spilled) {
            spillSortedRun();
        }
        finished = true;
    }

    private void sortInMemory() {
        allRows.sort((a, b) -> {
            for (SortSpec spec : sortSpecs) {
                int colIdx = spec.columnIndex;
                if (colIdx < 0 || colIdx >= a.length) continue;
                int cmp = compareValues(a[colIdx], b[colIdx]);
                if (!spec.ascending) cmp = -cmp;
                if (cmp != 0) return cmp;
            }
            return 0;
        });
    }

    private void spillSortedRun() {
        if (allRows.isEmpty()) return;

        sortInMemory();

        try {
            ColumnBatch batch = rowsToBatch(allRows);
            String spillFile = spillManager.createSpillFile("sort_run");
            spillManager.spillBatches(spillFile, schema, Collections.singletonList(batch));
            sortedRunFiles.add(spillFile);
            allRows.clear();
            spilled = true;
        } catch (IOException e) {
            LOG.warn("Failed to spill sorted run: {}", e.getMessage());
        }
    }

    private ColumnBatch rowsToBatch(List<Object[]> rows) {
        int colCount = schema.getColumnCount();
        int rowCount = rows.size();

        ColumnVector[] cols = new ColumnVector[colCount];
        for (int c = 0; c < colCount; c++) {
            cols[c] = VectorFactory.create(schema.getColumn(c).getDataType(), rowCount);
        }

        for (Object[] row : rows) {
            for (int c = 0; c < colCount; c++) {
                appendObjectValue(cols[c], row[c], schema.getColumn(c).getDataType());
            }
        }

        return new ColumnBatch(schema, cols, rowCount);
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

    @Override
    public void close() {
    }

    public boolean isFinished() { return finished; }
    public boolean isSpilled() { return spilled; }
    public List<String> getSortedRunFiles() { return sortedRunFiles; }
    public List<Object[]> getSortedRows() { return allRows; }
    public TableSchema getSchema() { return schema; }
    public List<SortSpec> getSortSpecs() { return sortSpecs; }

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

    public static class SortSpec {
        public final int columnIndex;
        public final boolean ascending;

        public SortSpec(int columnIndex, boolean ascending) {
            this.columnIndex = columnIndex;
            this.ascending = ascending;
        }
    }
}
