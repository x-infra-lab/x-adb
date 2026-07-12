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

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class HashAggSourceOperator implements SourceOperator {

    private static final Logger LOG = LoggerFactory.getLogger(HashAggSourceOperator.class);

    private final HashAggSinkOperator sink;
    private final TableSchema outputSchema;
    private Iterator<Map.Entry<String, HashAggSinkOperator.AccumulatorGroup>> iterator;
    private boolean exhausted;

    private int spillFileIndex;
    private SpillManager spillManager;
    private Iterator<Map.Entry<String, HashAggSinkOperator.AccumulatorGroup>> spillIterator;
    private Map<String, HashAggSinkOperator.AccumulatorGroup> spillHashTable;

    public HashAggSourceOperator(HashAggSinkOperator sink, TableSchema outputSchema) {
        this.sink = sink;
        this.outputSchema = outputSchema;
    }

    public void setSpillManager(SpillManager spillManager) {
        this.spillManager = spillManager;
    }

    @Override
    public boolean hasNext() {
        if (!sink.isFinished()) return false;

        if (!exhausted) {
            if (iterator == null) {
                iterator = sink.getHashTable().entrySet().iterator();
            }
            if (iterator.hasNext()) return true;
            exhausted = true;
        }

        if (spillIterator != null && spillIterator.hasNext()) return true;

        if (sink.isSpilled()) {
            return loadNextSpillPartition();
        }

        return false;
    }

    @Override
    public ColumnBatch getNext() {
        if (!sink.isFinished()) return null;

        Iterator<Map.Entry<String, HashAggSinkOperator.AccumulatorGroup>> currentIterator;
        if (!exhausted && iterator != null && iterator.hasNext()) {
            currentIterator = iterator;
        } else if (spillIterator != null && spillIterator.hasNext()) {
            currentIterator = spillIterator;
        } else {
            return null;
        }

        int batchSize = ColumnBatch.DEFAULT_BATCH_SIZE;
        int colCount = outputSchema.getColumnCount();
        ColumnVector[] columns = new ColumnVector[colCount];
        for (int c = 0; c < colCount; c++) {
            columns[c] = VectorFactory.create(outputSchema.getColumn(c).getDataType(), batchSize);
        }

        List<String> groupByCols = sink.getGroupByColumns();
        TableSchema inputSchema = sink.getInputSchema();
        int rowCount = 0;

        while (currentIterator.hasNext() && rowCount < batchSize) {
            Map.Entry<String, HashAggSinkOperator.AccumulatorGroup> entry = currentIterator.next();
            String key = entry.getKey();
            HashAggSinkOperator.AccumulatorGroup group = entry.getValue();

            if (!groupByCols.isEmpty()) {
                String[] parts = key.split("\0", -1);
                for (int g = 0; g < groupByCols.size() && g < parts.length; g++) {
                    DataType dt = inputSchema.getColumn(groupByCols.get(g)).getDataType();
                    appendParsedValue(columns[g], parts[g], dt);
                }
            }

            group.writeAggResults(columns, groupByCols.size(), outputSchema);
            rowCount++;
        }

        if (!exhausted && !iterator.hasNext()) {
            exhausted = true;
        }

        return new ColumnBatch(outputSchema, columns, rowCount);
    }

    private boolean loadNextSpillPartition() {
        List<String> spilledFiles = sink.getSpilledFiles();
        if (spillManager == null || spillFileIndex >= spilledFiles.size()) return false;

        while (spillFileIndex < spilledFiles.size()) {
            String spillFile = spilledFiles.get(spillFileIndex++);
            try {
                List<ColumnBatch> batches = spillManager.readSpillFile(spillFile, sink.getInputSchema());
                spillHashTable = new LinkedHashMap<>();

                for (ColumnBatch batch : batches) {
                    for (int row = 0; row < batch.getRowCount(); row++) {
                        String key = buildKey(batch, row);
                        HashAggSinkOperator.AccumulatorGroup group =
                                spillHashTable.computeIfAbsent(key, k ->
                                        new HashAggSinkOperator.AccumulatorGroup(
                                                sink.getGroupByColumns(), sink.getAggSpecs(),
                                                sink.getInputSchema()));
                        group.accumulate(batch, row);
                    }
                }

                spillIterator = spillHashTable.entrySet().iterator();
                if (spillIterator.hasNext()) return true;
            } catch (Exception e) {
                LOG.warn("Failed to read spill file {}: {}", spillFile, e.getMessage());
            }
        }
        return false;
    }

    private String buildKey(ColumnBatch batch, int row) {
        List<String> groupByCols = sink.getGroupByColumns();
        if (groupByCols.isEmpty()) return "";
        TableSchema inputSchema = sink.getInputSchema();
        StringBuilder sb = new StringBuilder();
        for (String col : groupByCols) {
            int idx = inputSchema.getColumnIndex(col);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) {
                sb.append("NULL");
            } else {
                sb.append(HashAggSinkOperator.valueAsString(vec, row));
            }
            sb.append('\0');
        }
        return sb.toString();
    }

    private void appendParsedValue(ColumnVector vec, String value, DataType type) {
        if ("NULL".equals(value)) {
            vec.appendNull();
            return;
        }
        switch (type) {
            case INT: case DATE: vec.appendInt(Integer.parseInt(value)); break;
            case BIGINT: case TIMESTAMP: vec.appendLong(Long.parseLong(value)); break;
            case FLOAT: vec.appendFloat(Float.parseFloat(value)); break;
            case DOUBLE: vec.appendDouble(Double.parseDouble(value)); break;
            case BOOLEAN: vec.appendBoolean(Boolean.parseBoolean(value)); break;
            case VARCHAR: vec.appendString(value); break;
            default: vec.appendString(value);
        }
    }

    @Override
    public void close() {
    }
}
