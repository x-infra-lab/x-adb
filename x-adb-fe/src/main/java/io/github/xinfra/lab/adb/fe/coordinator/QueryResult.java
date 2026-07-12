package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;

import java.util.Collections;
import java.util.List;

public class QueryResult {

    private final TableSchema schema;
    private final List<ColumnBatch> batches;
    private final String message;
    private final boolean success;

    private QueryResult(TableSchema schema, List<ColumnBatch> batches, String message, boolean success) {
        this.schema = schema;
        this.batches = batches != null ? batches : Collections.emptyList();
        this.message = message;
        this.success = success;
    }

    public static QueryResult data(TableSchema schema, List<ColumnBatch> batches) {
        return new QueryResult(schema, batches, null, true);
    }

    public static QueryResult ok(String message) {
        return new QueryResult(null, null, message, true);
    }

    public static QueryResult error(String message) {
        return new QueryResult(null, null, message, false);
    }

    public TableSchema getSchema() { return schema; }
    public List<ColumnBatch> getBatches() { return batches; }
    public String getMessage() { return message; }
    public boolean isSuccess() { return success; }
    public boolean hasData() { return schema != null; }

    public long getTotalRows() {
        long total = 0;
        for (ColumnBatch b : batches) {
            total += b.getRowCount();
        }
        return total;
    }
}
