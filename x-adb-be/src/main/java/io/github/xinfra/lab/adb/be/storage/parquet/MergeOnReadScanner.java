package io.github.xinfra.lab.adb.be.storage.parquet;

import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;

import java.util.ArrayList;
import java.util.List;

public class MergeOnReadScanner {

    public static List<ColumnBatch> merge(List<List<ColumnBatch>> rowsetBatches,
                                           TableSchema schema,
                                           List<String> keyColumns,
                                           KeysType keysType) {
        List<Object[]> allRows = new ArrayList<>();
        int colCount = schema.getColumnCount();

        for (List<ColumnBatch> batches : rowsetBatches) {
            for (ColumnBatch batch : batches) {
                for (int r = 0; r < batch.getRowCount(); r++) {
                    Object[] row = new Object[colCount];
                    for (int c = 0; c < colCount; c++) {
                        row[c] = extractValue(batch.getColumn(c), r);
                    }
                    allRows.add(row);
                }
            }
        }

        if (allRows.isEmpty()) {
            return new ArrayList<>();
        }

        int[] keyIndices = new int[keyColumns.size()];
        for (int i = 0; i < keyColumns.size(); i++) {
            keyIndices[i] = schema.getColumnIndex(keyColumns.get(i));
        }

        allRows.sort((a, b) -> compareKeys(a, b, keyIndices));

        List<Object[]> merged = new ArrayList<>();

        if (keysType == KeysType.UNIQUE_KEYS) {
            int i = 0;
            while (i < allRows.size()) {
                int j = i + 1;
                while (j < allRows.size() && sameKey(allRows.get(i), allRows.get(j), keyIndices)) {
                    j++;
                }
                merged.add(allRows.get(j - 1));
                i = j;
            }
        } else if (keysType == KeysType.AGGREGATE_KEYS) {
            int i = 0;
            while (i < allRows.size()) {
                int j = i + 1;
                while (j < allRows.size() && sameKey(allRows.get(i), allRows.get(j), keyIndices)) {
                    j++;
                }
                Object[] aggregated = aggregateRows(allRows, i, j, keyIndices, schema);
                merged.add(aggregated);
                i = j;
            }
        }

        return toBatches(merged, schema);
    }

    private static Object extractValue(ColumnVector vec, int row) {
        if (vec.isNull(row)) return null;
        switch (vec.getDataType()) {
            case BOOLEAN: return vec.getBoolean(row);
            case INT: return vec.getInt(row);
            case BIGINT: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return vec.getString(row);
            default: return vec.getString(row);
        }
    }

    @SuppressWarnings("unchecked")
    private static int compareKeys(Object[] a, Object[] b, int[] keyIndices) {
        for (int ki : keyIndices) {
            Object va = a[ki];
            Object vb = b[ki];
            if (va == null && vb == null) continue;
            if (va == null) return -1;
            if (vb == null) return 1;
            int cmp = ((Comparable<Object>) va).compareTo(vb);
            if (cmp != 0) return cmp;
        }
        return 0;
    }

    private static boolean sameKey(Object[] a, Object[] b, int[] keyIndices) {
        return compareKeys(a, b, keyIndices) == 0;
    }

    private static Object[] aggregateRows(List<Object[]> rows, int from, int to,
                                           int[] keyIndices, TableSchema schema) {
        int colCount = schema.getColumnCount();
        Object[] result = new Object[colCount];
        System.arraycopy(rows.get(from), 0, result, 0, colCount);

        boolean[] isKey = new boolean[colCount];
        for (int ki : keyIndices) {
            isKey[ki] = true;
        }

        for (int r = from + 1; r < to; r++) {
            Object[] row = rows.get(r);
            for (int c = 0; c < colCount; c++) {
                if (isKey[c]) continue;
                DataType dt = schema.getColumn(c).getDataType();
                result[c] = sumValues(result[c], row[c], dt);
            }
        }
        return result;
    }

    private static Object sumValues(Object a, Object b, DataType dt) {
        if (a == null) return b;
        if (b == null) return a;
        switch (dt) {
            case INT: return ((Integer) a) + ((Integer) b);
            case BIGINT: return ((Long) a) + ((Long) b);
            case FLOAT: return ((Float) a) + ((Float) b);
            case DOUBLE: return ((Double) a) + ((Double) b);
            default: return b;
        }
    }

    private static List<ColumnBatch> toBatches(List<Object[]> rows, TableSchema schema) {
        List<ColumnBatch> result = new ArrayList<>();
        if (rows.isEmpty()) return result;

        int colCount = schema.getColumnCount();
        int batchSize = ColumnBatch.DEFAULT_BATCH_SIZE;

        for (int start = 0; start < rows.size(); start += batchSize) {
            int end = Math.min(start + batchSize, rows.size());
            int count = end - start;

            ColumnVector[] columns = new ColumnVector[colCount];
            for (int c = 0; c < colCount; c++) {
                DataType dt = schema.getColumn(c).getDataType();
                ColumnVector vec = VectorFactory.create(dt, count);
                for (int r = start; r < end; r++) {
                    Object val = rows.get(r)[c];
                    appendValue(vec, val, dt);
                }
                columns[c] = vec;
            }
            result.add(new ColumnBatch(schema, columns, count));
        }
        return result;
    }

    private static void appendValue(ColumnVector vec, Object val, DataType dt) {
        if (val == null) {
            vec.appendNull();
            return;
        }
        switch (dt) {
            case BOOLEAN: vec.appendBoolean((Boolean) val); break;
            case INT: vec.appendInt((Integer) val); break;
            case BIGINT: vec.appendLong((Long) val); break;
            case FLOAT: vec.appendFloat((Float) val); break;
            case DOUBLE: vec.appendDouble((Double) val); break;
            case VARCHAR: vec.appendString((String) val); break;
            default: vec.appendString(val.toString()); break;
        }
    }
}
