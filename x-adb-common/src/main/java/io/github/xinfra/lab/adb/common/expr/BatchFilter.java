package io.github.xinfra.lab.adb.common.expr;

import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;

public final class BatchFilter {

    private BatchFilter() {
    }

    public static ColumnBatch filter(ColumnBatch batch, SelectionVector selection) {
        if (selection.isAllSelected()) {
            return batch;
        }
        if (selection.isNoneSelected()) {
            return emptyBatch(batch.getSchema());
        }

        int selectedCount = selection.getSelectedCount();
        TableSchema schema = batch.getSchema();
        int colCount = batch.getColumnCount();
        ColumnVector[] filtered = new ColumnVector[colCount];

        for (int c = 0; c < colCount; c++) {
            ColumnVector src = batch.getColumn(c);
            DataType dt = src.getDataType();
            ColumnVector dst = VectorFactory.create(dt, selectedCount);

            for (int r = 0; r < selection.getTotalCount(); r++) {
                if (!selection.isSelected(r)) continue;

                if (src.isNull(r)) {
                    dst.appendNull();
                    continue;
                }
                appendValue(dst, src, dt, r);
            }
            filtered[c] = dst;
        }
        return new ColumnBatch(schema, filtered, selectedCount);
    }

    public static ColumnBatch filter(ColumnBatch batch, Expr predicate, TableSchema schema) {
        SelectionVector selection = SelectionVector.fromPredicate(predicate, batch, schema);
        return filter(batch, selection);
    }

    public static ColumnBatch project(ColumnBatch batch, int[] columnIndices) {
        TableSchema srcSchema = batch.getSchema();
        TableSchema.Builder builder = TableSchema.builder();
        ColumnVector[] projected = new ColumnVector[columnIndices.length];

        for (int i = 0; i < columnIndices.length; i++) {
            int idx = columnIndices[i];
            builder.addColumn(srcSchema.getColumn(idx));
            projected[i] = batch.getColumn(idx);
        }
        return new ColumnBatch(builder.build(), projected, batch.getRowCount());
    }

    private static ColumnBatch emptyBatch(TableSchema schema) {
        int colCount = schema.getColumnCount();
        ColumnVector[] columns = new ColumnVector[colCount];
        for (int i = 0; i < colCount; i++) {
            columns[i] = VectorFactory.create(schema.getColumn(i).getDataType(), 0);
        }
        return new ColumnBatch(schema, columns, 0);
    }

    private static void appendValue(ColumnVector dst, ColumnVector src, DataType dt, int row) {
        switch (dt) {
            case BOOLEAN:
                dst.appendBoolean(src.getBoolean(row));
                break;
            case INT:
            case DATE:
                dst.appendInt(src.getInt(row));
                break;
            case BIGINT:
            case TIMESTAMP:
                dst.appendLong(src.getLong(row));
                break;
            case FLOAT:
                dst.appendFloat(src.getFloat(row));
                break;
            case DOUBLE:
                dst.appendDouble(src.getDouble(row));
                break;
            case VARCHAR:
                dst.appendString(src.getString(row));
                break;
            case DECIMAL:
                dst.appendBytes(src.getBytes(row));
                break;
            default:
                throw new UnsupportedOperationException("Unsupported type for filtering: " + dt);
        }
    }
}
