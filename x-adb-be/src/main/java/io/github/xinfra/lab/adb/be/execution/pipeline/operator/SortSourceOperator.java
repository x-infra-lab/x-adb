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
import java.util.List;
import java.util.PriorityQueue;

public class SortSourceOperator implements SourceOperator {

    private static final Logger LOG = LoggerFactory.getLogger(SortSourceOperator.class);

    private final SortSinkOperator sink;
    private int offset;

    private SpillManager spillManager;
    private boolean mergeInitialized;
    private PriorityQueue<MergeEntry> mergeHeap;
    private List<MergeRun> mergeRuns;
    private boolean mergeExhausted;

    public SortSourceOperator(SortSinkOperator sink) {
        this.sink = sink;
        this.offset = 0;
    }

    public void setSpillManager(SpillManager spillManager) {
        this.spillManager = spillManager;
    }

    @Override
    public boolean hasNext() {
        if (!sink.isFinished()) return false;

        if (sink.isSpilled()) {
            if (!mergeInitialized) initMerge();
            return !mergeExhausted && (mergeHeap != null && !mergeHeap.isEmpty());
        }

        return offset < sink.getSortedRows().size();
    }

    @Override
    public ColumnBatch getNext() {
        if (!sink.isFinished()) return null;

        if (sink.isSpilled()) {
            return getNextMerged();
        }

        TableSchema schema = sink.getSchema();
        List<Object[]> rows = sink.getSortedRows();
        int batchSize = Math.min(ColumnBatch.DEFAULT_BATCH_SIZE, rows.size() - offset);
        if (batchSize <= 0) return null;

        ColumnVector[] columns = new ColumnVector[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            columns[c] = VectorFactory.create(schema.getColumn(c).getDataType(), batchSize);
        }

        for (int r = 0; r < batchSize; r++) {
            Object[] row = rows.get(offset + r);
            for (int c = 0; c < schema.getColumnCount(); c++) {
                appendValue(columns[c], row[c], schema.getColumn(c).getDataType());
            }
        }

        offset += batchSize;
        return new ColumnBatch(schema, columns, batchSize);
    }

    private void initMerge() {
        mergeInitialized = true;
        mergeRuns = new ArrayList<>();

        List<SortSinkOperator.SortSpec> sortSpecs = sink.getSortSpecs();

        for (String spillFile : sink.getSortedRunFiles()) {
            try {
                List<ColumnBatch> batches = spillManager.readSpillFile(spillFile, sink.getSchema());
                List<Object[]> rows = new ArrayList<>();
                for (ColumnBatch batch : batches) {
                    for (int r = 0; r < batch.getRowCount(); r++) {
                        Object[] row = new Object[sink.getSchema().getColumnCount()];
                        for (int c = 0; c < sink.getSchema().getColumnCount(); c++) {
                            ColumnVector vec = batch.getColumn(c);
                            row[c] = vec.isNull(r) ? null : extractValue(vec, r);
                        }
                        rows.add(row);
                    }
                }
                mergeRuns.add(new MergeRun(rows));
            } catch (Exception e) {
                LOG.warn("Failed to read sort spill file {}: {}", spillFile, e.getMessage());
            }
        }

        mergeHeap = new PriorityQueue<>((a, b) -> {
            for (SortSinkOperator.SortSpec spec : sortSpecs) {
                int colIdx = spec.columnIndex;
                if (colIdx < 0 || colIdx >= a.row.length) continue;
                int cmp = compareValues(a.row[colIdx], b.row[colIdx]);
                if (!spec.ascending) cmp = -cmp;
                if (cmp != 0) return cmp;
            }
            return 0;
        });

        for (int i = 0; i < mergeRuns.size(); i++) {
            MergeRun run = mergeRuns.get(i);
            if (run.hasNext()) {
                mergeHeap.add(new MergeEntry(run.next(), i));
            }
        }
    }

    private ColumnBatch getNextMerged() {
        if (mergeHeap == null || mergeHeap.isEmpty()) {
            mergeExhausted = true;
            return null;
        }

        TableSchema schema = sink.getSchema();
        int batchSize = ColumnBatch.DEFAULT_BATCH_SIZE;
        ColumnVector[] columns = new ColumnVector[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            columns[c] = VectorFactory.create(schema.getColumn(c).getDataType(), batchSize);
        }

        int rowCount = 0;
        while (!mergeHeap.isEmpty() && rowCount < batchSize) {
            MergeEntry entry = mergeHeap.poll();
            Object[] row = entry.row;
            for (int c = 0; c < schema.getColumnCount(); c++) {
                appendValue(columns[c], row[c], schema.getColumn(c).getDataType());
            }
            rowCount++;

            MergeRun run = mergeRuns.get(entry.runIndex);
            if (run.hasNext()) {
                mergeHeap.add(new MergeEntry(run.next(), entry.runIndex));
            }
        }

        if (mergeHeap.isEmpty()) mergeExhausted = true;
        return new ColumnBatch(schema, columns, rowCount);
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

    @Override
    public void close() {
    }

    private static class MergeRun {
        private final List<Object[]> rows;
        private int index;

        MergeRun(List<Object[]> rows) {
            this.rows = rows;
            this.index = 0;
        }

        boolean hasNext() { return index < rows.size(); }
        Object[] next() { return rows.get(index++); }
    }

    private static class MergeEntry {
        final Object[] row;
        final int runIndex;

        MergeEntry(Object[] row, int runIndex) {
            this.row = row;
            this.runIndex = runIndex;
        }
    }
}
