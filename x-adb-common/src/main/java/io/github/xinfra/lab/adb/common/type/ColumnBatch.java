package io.github.xinfra.lab.adb.common.type;

import io.github.xinfra.lab.adb.common.schema.TableSchema;

import java.util.Objects;

public class ColumnBatch {

    public static final int DEFAULT_BATCH_SIZE = 4096;

    private final TableSchema schema;
    private final ColumnVector[] columns;
    private final int rowCount;

    public ColumnBatch(TableSchema schema, ColumnVector[] columns, int rowCount) {
        this.schema = Objects.requireNonNull(schema);
        this.columns = Objects.requireNonNull(columns);
        this.rowCount = rowCount;
    }

    public TableSchema getSchema() {
        return schema;
    }

    public ColumnVector getColumn(int index) {
        return columns[index];
    }

    public int getColumnCount() {
        return columns.length;
    }

    public int getRowCount() {
        return rowCount;
    }

    public ColumnBatch filterByIndices(int[] rowIndices) {
        int newRowCount = rowIndices.length;
        ColumnVector[] newColumns = new ColumnVector[columns.length];
        for (int c = 0; c < columns.length; c++) {
            ColumnVector src = columns[c];
            ColumnVector dst = VectorFactory.create(src.getDataType(), newRowCount);
            for (int idx : rowIndices) {
                if (src.isNull(idx)) {
                    dst.appendNull();
                } else {
                    switch (src.getDataType()) {
                        case BOOLEAN: dst.appendBoolean(src.getBoolean(idx)); break;
                        case INT: dst.appendInt(src.getInt(idx)); break;
                        case BIGINT: dst.appendLong(src.getLong(idx)); break;
                        case FLOAT: dst.appendFloat(src.getFloat(idx)); break;
                        case DOUBLE: dst.appendDouble(src.getDouble(idx)); break;
                        case VARCHAR: dst.appendString(src.getString(idx)); break;
                        default: dst.appendString(src.getString(idx)); break;
                    }
                }
            }
            newColumns[c] = dst;
        }
        return new ColumnBatch(schema, newColumns, newRowCount);
    }

    public long estimateBytes() {
        long bytes = 0;
        for (ColumnVector col : columns) {
            DataType dt = col.getDataType();
            if (dt.isFixedLength()) {
                bytes += (long) rowCount * dt.getFixedSize();
            } else {
                for (int i = 0; i < rowCount; i++) {
                    if (!col.isNull(i)) {
                        if (dt == DataType.VARCHAR) {
                            String s = col.getString(i);
                            bytes += s != null ? s.length() * 2L : 0;
                        } else if (dt == DataType.DECIMAL) {
                            byte[] b = col.getBytes(i);
                            bytes += b != null ? b.length : 0;
                        }
                    }
                }
            }
        }
        return bytes;
    }
}
