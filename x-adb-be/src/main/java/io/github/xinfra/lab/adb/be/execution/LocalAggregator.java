package io.github.xinfra.lab.adb.be.execution;

import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class LocalAggregator {

    private final List<Expr> groupByExprs;
    private final List<AggFunc> aggFunctions;

    public LocalAggregator(List<Expr> groupByExprs, List<AggFunc> aggFunctions) {
        this.groupByExprs = groupByExprs;
        this.aggFunctions = aggFunctions;
    }

    public ColumnBatch aggregate(List<ColumnBatch> batches, TableSchema sourceSchema) {
        boolean hasGroupBy = groupByExprs != null && !groupByExprs.isEmpty();
        List<String> groupByCols = new ArrayList<>();
        if (hasGroupBy) {
            for (Expr e : groupByExprs) {
                if (e instanceof ColumnRef) {
                    groupByCols.add(((ColumnRef) e).getColumnName());
                }
            }
        }

        Map<String, Accumulator[]> groups = new LinkedHashMap<>();

        for (ColumnBatch batch : batches) {
            for (int row = 0; row < batch.getRowCount(); row++) {
                String key = hasGroupBy ? buildKey(batch, groupByCols, sourceSchema, row) : "";
                Accumulator[] accs = groups.computeIfAbsent(key, k -> createAccumulators(sourceSchema));
                for (Accumulator acc : accs) {
                    acc.accumulate(batch, sourceSchema, row);
                }
            }
        }

        if (groups.isEmpty() && !hasGroupBy) {
            groups.put("", createAccumulators(sourceSchema));
        }

        int outputColCount = groupByCols.size() + aggFunctions.size();
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (String col : groupByCols) {
            schemaBuilder.addColumn(col, sourceSchema.getColumn(col).getDataType());
        }
        for (AggFunc fn : aggFunctions) {
            String name = fn.functionName + "(" + (fn.isStar ? "*" : columnName(fn.arg)) + ")";
            schemaBuilder.addColumn(name, inferPartialType(fn, sourceSchema));
        }
        TableSchema outputSchema = schemaBuilder.build();

        int rowCount = groups.size();
        ColumnVector[] columns = new ColumnVector[outputColCount];
        for (int c = 0; c < outputColCount; c++) {
            columns[c] = VectorFactory.create(outputSchema.getColumn(c).getDataType(), rowCount);
        }

        for (Map.Entry<String, Accumulator[]> entry : groups.entrySet()) {
            Accumulator[] accs = entry.getValue();
            int colOffset = 0;
            for (int g = 0; g < groupByCols.size(); g++) {
                accs[g].writeResult(columns[colOffset++]);
            }
            for (int a = 0; a < aggFunctions.size(); a++) {
                accs[groupByCols.size() + a].writeResult(columns[colOffset++]);
            }
        }

        return new ColumnBatch(outputSchema, columns, rowCount);
    }

    private Accumulator[] createAccumulators(TableSchema schema) {
        List<String> groupByCols = new ArrayList<>();
        if (groupByExprs != null) {
            for (Expr e : groupByExprs) {
                if (e instanceof ColumnRef) groupByCols.add(((ColumnRef) e).getColumnName());
            }
        }
        Accumulator[] accs = new Accumulator[groupByCols.size() + aggFunctions.size()];
        for (int i = 0; i < groupByCols.size(); i++) {
            accs[i] = new GroupValueAccumulator(groupByCols.get(i));
        }
        for (int i = 0; i < aggFunctions.size(); i++) {
            accs[groupByCols.size() + i] = createAggAccumulator(aggFunctions.get(i), schema);
        }
        return accs;
    }

    private Accumulator createAggAccumulator(AggFunc fn, TableSchema schema) {
        String colName = columnName(fn.arg);
        switch (fn.functionName.toUpperCase()) {
            case "COUNT": return new CountAccumulator(colName, fn.isStar);
            case "SUM":   return new SumAccumulator(colName, schema);
            case "MIN":   return new MinAccumulator(colName, schema);
            case "MAX":   return new MaxAccumulator(colName, schema);
            default:      return new CountAccumulator(colName, fn.isStar);
        }
    }

    private DataType inferPartialType(AggFunc fn, TableSchema schema) {
        String colName = columnName(fn.arg);
        switch (fn.functionName.toUpperCase()) {
            case "COUNT":
                return DataType.BIGINT;
            case "SUM":
                if (colName != null && schema.hasColumn(colName)) {
                    DataType dt = schema.getColumn(colName).getDataType();
                    if (dt == DataType.INT) return DataType.BIGINT;
                    return dt;
                }
                return DataType.DOUBLE;
            case "MIN":
            case "MAX":
                if (colName != null && schema.hasColumn(colName)) {
                    return schema.getColumn(colName).getDataType();
                }
                return DataType.DOUBLE;
            default:
                return DataType.DOUBLE;
        }
    }

    private static String columnName(Expr expr) {
        if (expr instanceof ColumnRef) return ((ColumnRef) expr).getColumnName();
        return null;
    }

    private static String buildKey(ColumnBatch batch, List<String> cols, TableSchema schema, int row) {
        StringBuilder sb = new StringBuilder();
        for (String col : cols) {
            int idx = schema.getColumnIndex(col);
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

    private static String valueAsString(ColumnVector vec, int row) {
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

    public static class AggFunc {
        public final String functionName;
        public final Expr arg;
        public final boolean isStar;

        public AggFunc(String functionName, Expr arg, boolean isStar) {
            this.functionName = functionName;
            this.arg = arg;
            this.isStar = isStar;
        }
    }

    // --- Accumulators ---
    private interface Accumulator {
        void accumulate(ColumnBatch batch, TableSchema schema, int row);
        void writeResult(ColumnVector output);
    }

    private static class GroupValueAccumulator implements Accumulator {
        private final String columnName;
        private Object value;
        private DataType type;
        private boolean set;

        GroupValueAccumulator(String columnName) { this.columnName = columnName; }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (set) return;
            int idx = schema.getColumnIndex(columnName);
            ColumnVector vec = batch.getColumn(idx);
            type = vec.getDataType();
            if (vec.isNull(row)) {
                value = null;
            } else {
                switch (type) {
                    case INT: case DATE: value = vec.getInt(row); break;
                    case BIGINT: case TIMESTAMP: value = vec.getLong(row); break;
                    case FLOAT: value = vec.getFloat(row); break;
                    case DOUBLE: value = vec.getDouble(row); break;
                    case BOOLEAN: value = vec.getBoolean(row); break;
                    case VARCHAR: value = vec.getString(row); break;
                    default: value = vec.getString(row); break;
                }
            }
            set = true;
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (value == null) { output.appendNull(); return; }
            switch (type) {
                case INT: case DATE: output.appendInt((Integer) value); break;
                case BIGINT: case TIMESTAMP: output.appendLong((Long) value); break;
                case FLOAT: output.appendFloat((Float) value); break;
                case DOUBLE: output.appendDouble((Double) value); break;
                case BOOLEAN: output.appendBoolean((Boolean) value); break;
                case VARCHAR: output.appendString((String) value); break;
                default: output.appendString(String.valueOf(value)); break;
            }
        }
    }

    private static class CountAccumulator implements Accumulator {
        private final String columnName;
        private final boolean isStar;
        private long count;

        CountAccumulator(String columnName, boolean isStar) {
            this.columnName = columnName;
            this.isStar = isStar;
        }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (isStar || columnName == null) {
                count++;
            } else {
                int idx = schema.getColumnIndex(columnName);
                if (!batch.getColumn(idx).isNull(row)) count++;
            }
        }

        @Override
        public void writeResult(ColumnVector output) { output.appendLong(count); }
    }

    private static class SumAccumulator implements Accumulator {
        private final String columnName;
        private double sum;
        private boolean hasValue;

        SumAccumulator(String columnName, TableSchema schema) { this.columnName = columnName; }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (columnName == null) return;
            int idx = schema.getColumnIndex(columnName);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) return;
            sum += toDouble(vec, row);
            hasValue = true;
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (!hasValue) { output.appendNull(); return; }
            switch (output.getDataType()) {
                case BIGINT: output.appendLong((long) sum); break;
                case INT: output.appendInt((int) sum); break;
                case FLOAT: output.appendFloat((float) sum); break;
                default: output.appendDouble(sum); break;
            }
        }
    }

    private static class MinAccumulator implements Accumulator {
        private final String columnName;
        private double minVal = Double.MAX_VALUE;
        private String minStr;
        private boolean hasValue;
        private final boolean isString;

        MinAccumulator(String columnName, TableSchema schema) {
            this.columnName = columnName;
            DataType dt = columnName != null && schema.hasColumn(columnName)
                    ? schema.getColumn(columnName).getDataType() : DataType.DOUBLE;
            this.isString = dt == DataType.VARCHAR;
        }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (columnName == null) return;
            int idx = schema.getColumnIndex(columnName);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) return;
            hasValue = true;
            if (isString) {
                String s = vec.getString(row);
                if (minStr == null || s.compareTo(minStr) < 0) minStr = s;
            } else {
                double v = toDouble(vec, row);
                if (v < minVal) minVal = v;
            }
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (!hasValue) { output.appendNull(); return; }
            if (isString) { output.appendString(minStr); return; }
            switch (output.getDataType()) {
                case INT: output.appendInt((int) minVal); break;
                case BIGINT: output.appendLong((long) minVal); break;
                case FLOAT: output.appendFloat((float) minVal); break;
                default: output.appendDouble(minVal); break;
            }
        }
    }

    private static class MaxAccumulator implements Accumulator {
        private final String columnName;
        private double maxVal = -Double.MAX_VALUE;
        private String maxStr;
        private boolean hasValue;
        private final boolean isString;

        MaxAccumulator(String columnName, TableSchema schema) {
            this.columnName = columnName;
            DataType dt = columnName != null && schema.hasColumn(columnName)
                    ? schema.getColumn(columnName).getDataType() : DataType.DOUBLE;
            this.isString = dt == DataType.VARCHAR;
        }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (columnName == null) return;
            int idx = schema.getColumnIndex(columnName);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) return;
            hasValue = true;
            if (isString) {
                String s = vec.getString(row);
                if (maxStr == null || s.compareTo(maxStr) > 0) maxStr = s;
            } else {
                double v = toDouble(vec, row);
                if (v > maxVal) maxVal = v;
            }
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (!hasValue) { output.appendNull(); return; }
            if (isString) { output.appendString(maxStr); return; }
            switch (output.getDataType()) {
                case INT: output.appendInt((int) maxVal); break;
                case BIGINT: output.appendLong((long) maxVal); break;
                case FLOAT: output.appendFloat((float) maxVal); break;
                default: output.appendDouble(maxVal); break;
            }
        }
    }
}
