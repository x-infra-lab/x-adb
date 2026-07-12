package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class AggregationExecutor {

    public static ColumnBatch execute(List<ColumnBatch> inputBatches,
                                       List<ParsedStatement.SelectItem> selectItems,
                                       List<Expr> groupByExprs,
                                       TableSchema sourceSchema) {
        boolean hasGroupBy = groupByExprs != null && !groupByExprs.isEmpty();

        List<String> groupByColumns = new ArrayList<>();
        if (hasGroupBy) {
            for (Expr e : groupByExprs) {
                if (e instanceof ColumnRef) {
                    groupByColumns.add(((ColumnRef) e).getColumnName());
                }
            }
        }

        Map<String, List<AggAccumulator>> groups = new LinkedHashMap<>();

        for (ColumnBatch batch : inputBatches) {
            for (int row = 0; row < batch.getRowCount(); row++) {
                String groupKey = hasGroupBy ? buildGroupKey(batch, groupByColumns, sourceSchema, row) : "";

                List<AggAccumulator> accumulators = groups.computeIfAbsent(groupKey, k -> {
                    List<AggAccumulator> accs = new ArrayList<>();
                    for (ParsedStatement.SelectItem item : selectItems) {
                        accs.add(createAccumulator(item, sourceSchema));
                    }
                    return accs;
                });

                for (int i = 0; i < selectItems.size(); i++) {
                    accumulators.get(i).accumulate(batch, sourceSchema, row);
                }
            }
        }

        if (groups.isEmpty() && !hasGroupBy) {
            List<AggAccumulator> accs = new ArrayList<>();
            for (ParsedStatement.SelectItem item : selectItems) {
                accs.add(createAccumulator(item, sourceSchema));
            }
            groups.put("", accs);
        }

        int colCount = selectItems.size();
        TableSchema.Builder resultSchemaBuilder = TableSchema.builder();
        for (int i = 0; i < colCount; i++) {
            ParsedStatement.SelectItem item = selectItems.get(i);
            String name = item.getAlias() != null ? item.getAlias() : inferColumnName(item);
            DataType type = inferResultType(item, sourceSchema);
            resultSchemaBuilder.addColumn(name, type);
        }
        TableSchema resultSchema = resultSchemaBuilder.build();

        int rowCount = groups.size();
        ColumnVector[] columns = new ColumnVector[colCount];
        for (int c = 0; c < colCount; c++) {
            columns[c] = VectorFactory.create(resultSchema.getColumn(c).getDataType(), rowCount);
        }

        for (List<AggAccumulator> accs : groups.values()) {
            for (int c = 0; c < colCount; c++) {
                accs.get(c).writeResult(columns[c]);
            }
        }

        return new ColumnBatch(resultSchema, columns, rowCount);
    }

    private static String buildGroupKey(ColumnBatch batch, List<String> groupByColumns,
                                         TableSchema schema, int row) {
        StringBuilder sb = new StringBuilder();
        for (String col : groupByColumns) {
            int idx = schema.getColumnIndex(col);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) {
                sb.append("NULL");
            } else {
                sb.append(getValueAsString(vec, row));
            }
            sb.append('\0');
        }
        return sb.toString();
    }

    private static String getValueAsString(ColumnVector vec, int row) {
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

    private static AggAccumulator createAccumulator(ParsedStatement.SelectItem item, TableSchema schema) {
        if (item.getExpr() instanceof FunctionCallExpr) {
            FunctionCallExpr fn = (FunctionCallExpr) item.getExpr();
            String funcName = fn.getFunctionName().toUpperCase();
            String colName = null;
            if (!fn.isStar() && !fn.getArgs().isEmpty() && fn.getArgs().get(0) instanceof ColumnRef) {
                colName = ((ColumnRef) fn.getArgs().get(0)).getColumnName();
            }

            switch (funcName) {
                case "COUNT": return new CountAccumulator(colName, fn.isStar());
                case "SUM": return new SumAccumulator(colName, schema);
                case "MIN": return new MinAccumulator(colName, schema);
                case "MAX": return new MaxAccumulator(colName, schema);
                case "AVG": return new AvgAccumulator(colName, schema);
            }
        }

        if (item.getExpr() instanceof ColumnRef) {
            return new GroupByValueAccumulator(((ColumnRef) item.getExpr()).getColumnName());
        }

        return new GroupByValueAccumulator(null);
    }

    private static String inferColumnName(ParsedStatement.SelectItem item) {
        if (item.getExpr() != null) return item.getExpr().toString();
        return "?";
    }

    private static DataType inferResultType(ParsedStatement.SelectItem item, TableSchema schema) {
        if (item.getExpr() instanceof FunctionCallExpr) {
            FunctionCallExpr fn = (FunctionCallExpr) item.getExpr();
            String funcName = fn.getFunctionName().toUpperCase();
            if ("COUNT".equals(funcName)) return DataType.BIGINT;
            if ("AVG".equals(funcName)) return DataType.DOUBLE;
            if (("SUM".equals(funcName) || "MIN".equals(funcName) || "MAX".equals(funcName))
                    && !fn.getArgs().isEmpty() && fn.getArgs().get(0) instanceof ColumnRef) {
                String col = ((ColumnRef) fn.getArgs().get(0)).getColumnName();
                if (schema.hasColumn(col)) {
                    DataType dt = schema.getColumn(col).getDataType();
                    if ("SUM".equals(funcName) && dt == DataType.INT) return DataType.BIGINT;
                    return dt;
                }
            }
        }
        if (item.getExpr() instanceof ColumnRef) {
            String col = ((ColumnRef) item.getExpr()).getColumnName();
            if (schema.hasColumn(col)) return schema.getColumn(col).getDataType();
        }
        return DataType.VARCHAR;
    }

    public static ColumnBatch mergePartials(List<ColumnBatch> partialBatches,
                                               List<ParsedStatement.SelectItem> selectItems,
                                               List<Expr> groupByExprs,
                                               List<String> originalFuncNames,
                                               TableSchema sourceSchema) {
        boolean hasGroupBy = groupByExprs != null && !groupByExprs.isEmpty();
        List<String> groupByCols = new ArrayList<>();
        if (hasGroupBy) {
            for (Expr e : groupByExprs) {
                if (e instanceof ColumnRef) groupByCols.add(((ColumnRef) e).getColumnName());
            }
        }

        int partialColOffset = groupByCols.size();

        Map<String, double[]> mergedSums = new LinkedHashMap<>();
        Map<String, long[]> mergedCounts = new LinkedHashMap<>();
        Map<String, double[]> mergedMins = new LinkedHashMap<>();
        Map<String, double[]> mergedMaxs = new LinkedHashMap<>();
        Map<String, String[]> mergedMinStrs = new LinkedHashMap<>();
        Map<String, String[]> mergedMaxStrs = new LinkedHashMap<>();
        Map<String, boolean[]> mergedHasValue = new LinkedHashMap<>();
        Map<String, Object[]> mergedGroupValues = new LinkedHashMap<>();

        int decomposedCount = 0;
        List<Boolean> isStringAgg = new ArrayList<>();
        for (int i = 0; i < originalFuncNames.size(); i++) {
            String fn = originalFuncNames.get(i);
            if ("AVG".equals(fn)) {
                decomposedCount += 2;
                isStringAgg.add(false);
            } else if ("GROUP_BY".equals(fn)) {
                isStringAgg.add(false);
            } else {
                decomposedCount++;
                if ("MIN".equals(fn) || "MAX".equals(fn)) {
                    ParsedStatement.SelectItem item = selectItems.get(i);
                    if (item.getExpr() instanceof FunctionCallExpr) {
                        FunctionCallExpr fce = (FunctionCallExpr) item.getExpr();
                        if (!fce.getArgs().isEmpty() && fce.getArgs().get(0) instanceof ColumnRef) {
                            String col = ((ColumnRef) fce.getArgs().get(0)).getColumnName();
                            isStringAgg.add(sourceSchema.hasColumn(col)
                                    && sourceSchema.getColumn(col).getDataType() == DataType.VARCHAR);
                        } else {
                            isStringAgg.add(false);
                        }
                    } else {
                        isStringAgg.add(false);
                    }
                } else {
                    isStringAgg.add(false);
                }
            }
        }

        int totalAggSlots = originalFuncNames.size();

        for (ColumnBatch batch : partialBatches) {
            for (int row = 0; row < batch.getRowCount(); row++) {
                String groupKey = "";
                if (hasGroupBy) {
                    StringBuilder sb = new StringBuilder();
                    for (int g = 0; g < groupByCols.size(); g++) {
                        ColumnVector vec = batch.getColumn(g);
                        if (vec.isNull(row)) sb.append("NULL");
                        else sb.append(getValueAsString(vec, row));
                        sb.append('\0');
                    }
                    groupKey = sb.toString();
                }

                if (!mergedSums.containsKey(groupKey)) {
                    mergedSums.put(groupKey, new double[totalAggSlots]);
                    mergedCounts.put(groupKey, new long[totalAggSlots]);
                    mergedMins.put(groupKey, new double[totalAggSlots]);
                    mergedMaxs.put(groupKey, new double[totalAggSlots]);
                    mergedMinStrs.put(groupKey, new String[totalAggSlots]);
                    mergedMaxStrs.put(groupKey, new String[totalAggSlots]);
                    mergedHasValue.put(groupKey, new boolean[totalAggSlots]);
                    java.util.Arrays.fill(mergedMins.get(groupKey), Double.MAX_VALUE);
                    java.util.Arrays.fill(mergedMaxs.get(groupKey), -Double.MAX_VALUE);

                    if (hasGroupBy) {
                        Object[] gv = new Object[groupByCols.size()];
                        for (int g = 0; g < groupByCols.size(); g++) {
                            ColumnVector vec = batch.getColumn(g);
                            gv[g] = vec.isNull(row) ? null : extractObj(vec, row);
                        }
                        mergedGroupValues.put(groupKey, gv);
                    }
                }

                double[] sums = mergedSums.get(groupKey);
                long[] counts = mergedCounts.get(groupKey);
                double[] mins = mergedMins.get(groupKey);
                double[] maxs = mergedMaxs.get(groupKey);
                String[] minStrs = mergedMinStrs.get(groupKey);
                String[] maxStrs = mergedMaxStrs.get(groupKey);
                boolean[] hasVal = mergedHasValue.get(groupKey);

                int partialIdx = partialColOffset;
                int aggIdx = 0;
                for (int i = 0; i < originalFuncNames.size(); i++) {
                    String fn = originalFuncNames.get(i);
                    if ("GROUP_BY".equals(fn)) {
                        aggIdx++;
                        continue;
                    }

                    if ("AVG".equals(fn)) {
                        ColumnVector sumVec = batch.getColumn(partialIdx++);
                        ColumnVector countVec = batch.getColumn(partialIdx++);
                        if (!sumVec.isNull(row)) {
                            sums[aggIdx] += toDoubleVal(sumVec, row);
                            hasVal[aggIdx] = true;
                        }
                        if (!countVec.isNull(row)) {
                            counts[aggIdx] += countVec.getLong(row);
                        }
                    } else if ("COUNT".equals(fn)) {
                        ColumnVector vec = batch.getColumn(partialIdx++);
                        if (!vec.isNull(row)) {
                            counts[aggIdx] += vec.getLong(row);
                            hasVal[aggIdx] = true;
                        }
                    } else if ("SUM".equals(fn)) {
                        ColumnVector vec = batch.getColumn(partialIdx++);
                        if (!vec.isNull(row)) {
                            sums[aggIdx] += toDoubleVal(vec, row);
                            hasVal[aggIdx] = true;
                        }
                    } else if ("MIN".equals(fn)) {
                        ColumnVector vec = batch.getColumn(partialIdx++);
                        if (!vec.isNull(row)) {
                            hasVal[aggIdx] = true;
                            if (isStringAgg.get(aggIdx)) {
                                String s = vec.getString(row);
                                if (minStrs[aggIdx] == null || s.compareTo(minStrs[aggIdx]) < 0)
                                    minStrs[aggIdx] = s;
                            } else {
                                double v = toDoubleVal(vec, row);
                                if (v < mins[aggIdx]) mins[aggIdx] = v;
                            }
                        }
                    } else if ("MAX".equals(fn)) {
                        ColumnVector vec = batch.getColumn(partialIdx++);
                        if (!vec.isNull(row)) {
                            hasVal[aggIdx] = true;
                            if (isStringAgg.get(aggIdx)) {
                                String s = vec.getString(row);
                                if (maxStrs[aggIdx] == null || s.compareTo(maxStrs[aggIdx]) > 0)
                                    maxStrs[aggIdx] = s;
                            } else {
                                double v = toDoubleVal(vec, row);
                                if (v > maxs[aggIdx]) maxs[aggIdx] = v;
                            }
                        }
                    }
                    aggIdx++;
                }
            }
        }

        if (mergedSums.isEmpty() && !hasGroupBy) {
            mergedSums.put("", new double[totalAggSlots]);
            mergedCounts.put("", new long[totalAggSlots]);
            mergedMins.put("", new double[totalAggSlots]);
            mergedMaxs.put("", new double[totalAggSlots]);
            mergedMinStrs.put("", new String[totalAggSlots]);
            mergedMaxStrs.put("", new String[totalAggSlots]);
            mergedHasValue.put("", new boolean[totalAggSlots]);
            java.util.Arrays.fill(mergedMins.get(""), Double.MAX_VALUE);
            java.util.Arrays.fill(mergedMaxs.get(""), -Double.MAX_VALUE);
        }

        int outColCount = selectItems.size();
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (int i = 0; i < outColCount; i++) {
            ParsedStatement.SelectItem item = selectItems.get(i);
            String name = item.getAlias() != null ? item.getAlias() : inferColumnName(item);
            DataType type = inferResultType(item, sourceSchema);
            schemaBuilder.addColumn(name, type);
        }
        TableSchema resultSchema = schemaBuilder.build();

        int rowCount = mergedSums.size();
        ColumnVector[] columns = new ColumnVector[outColCount];
        for (int c = 0; c < outColCount; c++) {
            columns[c] = VectorFactory.create(resultSchema.getColumn(c).getDataType(), rowCount);
        }

        int groupKeyIdx = 0;
        for (String groupKey : mergedSums.keySet()) {
            double[] sums = mergedSums.get(groupKey);
            long[] counts = mergedCounts.get(groupKey);
            double[] mins = mergedMins.get(groupKey);
            double[] maxs = mergedMaxs.get(groupKey);
            String[] minStrs = mergedMinStrs.get(groupKey);
            String[] maxStrs = mergedMaxStrs.get(groupKey);
            boolean[] hasVal = mergedHasValue.get(groupKey);
            Object[] groupVals = mergedGroupValues.get(groupKey);

            int gbIdx = 0;
            int aggIdx = 0;
            for (int i = 0; i < outColCount; i++) {
                String fn = originalFuncNames.get(i);
                DataType outType = resultSchema.getColumn(i).getDataType();

                if ("GROUP_BY".equals(fn)) {
                    if (groupVals != null && gbIdx < groupVals.length) {
                        appendObjToVec(columns[i], groupVals[gbIdx], outType);
                    } else {
                        columns[i].appendNull();
                    }
                    gbIdx++;
                    aggIdx++;
                } else if ("COUNT".equals(fn)) {
                    columns[i].appendLong(counts[aggIdx]);
                    aggIdx++;
                } else if ("SUM".equals(fn)) {
                    if (!hasVal[aggIdx]) {
                        columns[i].appendNull();
                    } else {
                        appendNumeric(columns[i], outType, sums[aggIdx]);
                    }
                    aggIdx++;
                } else if ("AVG".equals(fn)) {
                    if (counts[aggIdx] == 0) {
                        columns[i].appendNull();
                    } else {
                        columns[i].appendDouble(sums[aggIdx] / counts[aggIdx]);
                    }
                    aggIdx++;
                } else if ("MIN".equals(fn)) {
                    if (!hasVal[aggIdx]) {
                        columns[i].appendNull();
                    } else if (isStringAgg.get(aggIdx)) {
                        columns[i].appendString(minStrs[aggIdx]);
                    } else {
                        appendNumeric(columns[i], outType, mins[aggIdx]);
                    }
                    aggIdx++;
                } else if ("MAX".equals(fn)) {
                    if (!hasVal[aggIdx]) {
                        columns[i].appendNull();
                    } else if (isStringAgg.get(aggIdx)) {
                        columns[i].appendString(maxStrs[aggIdx]);
                    } else {
                        appendNumeric(columns[i], outType, maxs[aggIdx]);
                    }
                    aggIdx++;
                }
            }
            groupKeyIdx++;
        }

        return new ColumnBatch(resultSchema, columns, rowCount);
    }

    private static double toDoubleVal(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case INT: case DATE: return vec.getInt(row);
            case BIGINT: case TIMESTAMP: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return Double.parseDouble(vec.getString(row));
            default: return 0;
        }
    }

    private static Object extractObj(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case INT: case DATE: return vec.getInt(row);
            case BIGINT: case TIMESTAMP: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case BOOLEAN: return vec.getBoolean(row);
            case VARCHAR: return vec.getString(row);
            default: return vec.getString(row);
        }
    }

    private static void appendObjToVec(ColumnVector vec, Object val, DataType type) {
        if (val == null) { vec.appendNull(); return; }
        switch (type) {
            case INT: case DATE: vec.appendInt((Integer) val); break;
            case BIGINT: case TIMESTAMP: vec.appendLong((Long) val); break;
            case FLOAT: vec.appendFloat((Float) val); break;
            case DOUBLE: vec.appendDouble((Double) val); break;
            case BOOLEAN: vec.appendBoolean((Boolean) val); break;
            case VARCHAR: vec.appendString((String) val); break;
            default: vec.appendString(String.valueOf(val)); break;
        }
    }

    private static void appendNumeric(ColumnVector vec, DataType type, double value) {
        switch (type) {
            case INT: vec.appendInt((int) value); break;
            case BIGINT: vec.appendLong((long) value); break;
            case FLOAT: vec.appendFloat((float) value); break;
            default: vec.appendDouble(value); break;
        }
    }

    // --- Accumulators ---
    private interface AggAccumulator {
        void accumulate(ColumnBatch batch, TableSchema schema, int row);
        void writeResult(ColumnVector output);
    }

    private static class CountAccumulator implements AggAccumulator {
        private final String columnName;
        private final boolean isStar;
        private long count = 0;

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
        public void writeResult(ColumnVector output) {
            output.appendLong(count);
        }
    }

    private static class SumAccumulator implements AggAccumulator {
        private final String columnName;
        private final DataType colType;
        private double sum = 0;
        private boolean hasValue = false;

        SumAccumulator(String columnName, TableSchema schema) {
            this.columnName = columnName;
            this.colType = columnName != null && schema.hasColumn(columnName)
                    ? schema.getColumn(columnName).getDataType() : DataType.DOUBLE;
        }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (columnName == null) return;
            int idx = schema.getColumnIndex(columnName);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) return;
            sum += toDoubleValue(vec, row);
            hasValue = true;
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (!hasValue) { output.appendNull(); return; }
            DataType outType = output.getDataType();
            if (outType == DataType.BIGINT) output.appendLong((long) sum);
            else if (outType == DataType.INT) output.appendInt((int) sum);
            else output.appendDouble(sum);
        }
    }

    private static class MinAccumulator implements AggAccumulator {
        private final String columnName;
        private double minVal = Double.MAX_VALUE;
        private String minStr = null;
        private boolean hasValue = false;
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
                double v = toDoubleValue(vec, row);
                if (v < minVal) minVal = v;
            }
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (!hasValue) { output.appendNull(); return; }
            if (isString) { output.appendString(minStr); return; }
            appendNumericResult(output, minVal);
        }
    }

    private static class MaxAccumulator implements AggAccumulator {
        private final String columnName;
        private double maxVal = -Double.MAX_VALUE;
        private String maxStr = null;
        private boolean hasValue = false;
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
                double v = toDoubleValue(vec, row);
                if (v > maxVal) maxVal = v;
            }
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (!hasValue) { output.appendNull(); return; }
            if (isString) { output.appendString(maxStr); return; }
            appendNumericResult(output, maxVal);
        }
    }

    private static class AvgAccumulator implements AggAccumulator {
        private final String columnName;
        private double sum = 0;
        private long count = 0;

        AvgAccumulator(String columnName, TableSchema schema) {
            this.columnName = columnName;
        }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (columnName == null) return;
            int idx = schema.getColumnIndex(columnName);
            ColumnVector vec = batch.getColumn(idx);
            if (vec.isNull(row)) return;
            sum += toDoubleValue(vec, row);
            count++;
        }

        @Override
        public void writeResult(ColumnVector output) {
            if (count == 0) { output.appendNull(); return; }
            output.appendDouble(sum / count);
        }
    }

    private static class GroupByValueAccumulator implements AggAccumulator {
        private final String columnName;
        private Object value;
        private DataType type;
        private boolean set = false;

        GroupByValueAccumulator(String columnName) {
            this.columnName = columnName;
        }

        @Override
        public void accumulate(ColumnBatch batch, TableSchema schema, int row) {
            if (set || columnName == null) return;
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

    private static double toDoubleValue(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case INT: case DATE: return vec.getInt(row);
            case BIGINT: case TIMESTAMP: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return Double.parseDouble(vec.getString(row));
            default: return 0;
        }
    }

    private static void appendNumericResult(ColumnVector output, double value) {
        switch (output.getDataType()) {
            case INT: output.appendInt((int) value); break;
            case BIGINT: output.appendLong((long) value); break;
            case FLOAT: output.appendFloat((float) value); break;
            default: output.appendDouble(value); break;
        }
    }
}
