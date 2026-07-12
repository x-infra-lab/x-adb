package io.github.xinfra.lab.adb.be.execution;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class LocalJoinExecutor {

    public static ColumnBatch execute(List<ColumnBatch> leftBatches,
                                       List<ColumnBatch> rightBatches,
                                       Expr joinCondition, String joinType) {
        if (leftBatches.isEmpty() && rightBatches.isEmpty()) {
            return emptyBatch();
        }

        TableSchema leftSchema = leftBatches.isEmpty() ? null : leftBatches.get(0).getSchema();
        TableSchema rightSchema = rightBatches.isEmpty() ? null : rightBatches.get(0).getSchema();

        if (leftSchema == null || rightSchema == null) {
            return emptyBatch();
        }

        String leftCol = null;
        String rightCol = null;
        if (joinCondition instanceof BinaryExpr) {
            BinaryExpr cond = (BinaryExpr) joinCondition;
            if (cond.getLeft() instanceof ColumnRef && cond.getRight() instanceof ColumnRef) {
                String col1 = ((ColumnRef) cond.getLeft()).getColumnName();
                String col2 = ((ColumnRef) cond.getRight()).getColumnName();
                if (leftSchema.hasColumn(col1) && rightSchema.hasColumn(col2)) {
                    leftCol = col1;
                    rightCol = col2;
                } else if (leftSchema.hasColumn(col2) && rightSchema.hasColumn(col1)) {
                    leftCol = col2;
                    rightCol = col1;
                }
            }
        }

        Map<String, List<Object[]>> hashTable = new HashMap<>();
        for (ColumnBatch batch : rightBatches) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                String key = rightCol != null ? getKeyValue(batch, rightSchema, rightCol, r) : "";
                hashTable.computeIfAbsent(key, k -> new ArrayList<>()).add(extractRow(batch, rightSchema, r));
            }
        }

        int totalCols = leftSchema.getColumnCount() + rightSchema.getColumnCount();
        List<Object[]> resultRows = new ArrayList<>();
        boolean isLeft = "LEFT".equalsIgnoreCase(joinType);

        for (ColumnBatch batch : leftBatches) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                String key = leftCol != null ? getKeyValue(batch, leftSchema, leftCol, r) : "";
                Object[] leftRow = extractRow(batch, leftSchema, r);
                List<Object[]> matches = hashTable.get(key);

                if (matches != null) {
                    for (Object[] rightRow : matches) {
                        Object[] combined = new Object[totalCols];
                        System.arraycopy(leftRow, 0, combined, 0, leftRow.length);
                        System.arraycopy(rightRow, 0, combined, leftRow.length, rightRow.length);
                        resultRows.add(combined);
                    }
                } else if (isLeft) {
                    Object[] combined = new Object[totalCols];
                    System.arraycopy(leftRow, 0, combined, 0, leftRow.length);
                    resultRows.add(combined);
                }
            }
        }

        TableSchema.Builder schemaBuilder = TableSchema.builder();
        DataType[] types = new DataType[totalCols];
        for (int i = 0; i < leftSchema.getColumnCount(); i++) {
            schemaBuilder.addColumn(leftSchema.getColumn(i).getName(), leftSchema.getColumn(i).getDataType());
            types[i] = leftSchema.getColumn(i).getDataType();
        }
        for (int i = 0; i < rightSchema.getColumnCount(); i++) {
            int idx = leftSchema.getColumnCount() + i;
            schemaBuilder.addColumn(rightSchema.getColumn(i).getName(), rightSchema.getColumn(i).getDataType());
            types[idx] = rightSchema.getColumn(i).getDataType();
        }
        TableSchema outputSchema = schemaBuilder.build();

        return buildBatch(resultRows, outputSchema, types);
    }

    private static String getKeyValue(ColumnBatch batch, TableSchema schema, String colName, int row) {
        int idx = schema.getColumnIndex(colName);
        ColumnVector vec = batch.getColumn(idx);
        if (vec.isNull(row)) return "NULL";
        return String.valueOf(extractValue(vec, row));
    }

    private static Object[] extractRow(ColumnBatch batch, TableSchema schema, int row) {
        Object[] values = new Object[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            ColumnVector vec = batch.getColumn(c);
            values[c] = vec.isNull(row) ? null : extractValue(vec, row);
        }
        return values;
    }

    private static Object extractValue(ColumnVector vec, int row) {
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

    private static ColumnBatch buildBatch(List<Object[]> rows, TableSchema schema, DataType[] types) {
        int colCount = schema.getColumnCount();
        ColumnVector[] columns = new ColumnVector[colCount];
        for (int c = 0; c < colCount; c++) {
            columns[c] = VectorFactory.create(types[c], rows.size());
        }

        for (Object[] row : rows) {
            for (int c = 0; c < colCount; c++) {
                appendValue(columns[c], row[c], types[c]);
            }
        }

        return new ColumnBatch(schema, columns, rows.size());
    }

    private static void appendValue(ColumnVector vec, Object value, DataType type) {
        if (value == null) { vec.appendNull(); return; }
        switch (type) {
            case BOOLEAN: vec.appendBoolean((Boolean) value); break;
            case INT: case DATE: vec.appendInt((Integer) value); break;
            case BIGINT: case TIMESTAMP: vec.appendLong((Long) value); break;
            case FLOAT: vec.appendFloat((Float) value); break;
            case DOUBLE: vec.appendDouble((Double) value); break;
            case VARCHAR: vec.appendString((String) value); break;
            default: vec.appendString(String.valueOf(value)); break;
        }
    }

    private static ColumnBatch emptyBatch() {
        TableSchema schema = TableSchema.builder().build();
        return new ColumnBatch(schema, new ColumnVector[0], 0);
    }
}
