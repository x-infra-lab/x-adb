package io.github.xinfra.lab.adb.be.storage.parquet;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.DataType;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.io.api.Binary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ParquetFilterConverter {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetFilterConverter.class);

    public static FilterPredicate convert(Expr expr, TableSchema schema) {
        try {
            return doConvert(expr, schema);
        } catch (Exception e) {
            LOG.debug("Cannot convert predicate to Parquet filter: {}", e.getMessage());
            return null;
        }
    }

    private static FilterPredicate doConvert(Expr expr, TableSchema schema) {
        if (!(expr instanceof BinaryExpr)) return null;
        BinaryExpr bin = (BinaryExpr) expr;

        if (bin.getOp() == BinaryExpr.Op.AND) {
            FilterPredicate left = doConvert(bin.getLeft(), schema);
            FilterPredicate right = doConvert(bin.getRight(), schema);
            if (left != null && right != null) return FilterApi.and(left, right);
            return left != null ? left : right;
        }

        if (bin.getOp() == BinaryExpr.Op.OR) {
            FilterPredicate left = doConvert(bin.getLeft(), schema);
            FilterPredicate right = doConvert(bin.getRight(), schema);
            if (left != null && right != null) return FilterApi.or(left, right);
            return null;
        }

        ColumnRef colRef = null;
        LiteralExpr literal = null;
        boolean reversed = false;

        if (bin.getLeft() instanceof ColumnRef && bin.getRight() instanceof LiteralExpr) {
            colRef = (ColumnRef) bin.getLeft();
            literal = (LiteralExpr) bin.getRight();
        } else if (bin.getLeft() instanceof LiteralExpr && bin.getRight() instanceof ColumnRef) {
            colRef = (ColumnRef) bin.getRight();
            literal = (LiteralExpr) bin.getLeft();
            reversed = true;
        }

        if (colRef == null || literal == null || literal.isNull()) return null;
        if (!schema.hasColumn(colRef.getColumnName())) return null;

        DataType dataType = schema.getColumn(colRef.getColumnName()).getDataType();
        String colName = colRef.getColumnName();
        BinaryExpr.Op op = reversed ? reverseOp(bin.getOp()) : bin.getOp();

        return buildFilter(colName, dataType, op, literal.getValue());
    }

    private static String stripQuotes(String s) {
        if (s != null && s.startsWith("'") && s.endsWith("'") && s.length() >= 2) {
            return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private static FilterPredicate buildFilter(String colName, DataType dataType,
                                                BinaryExpr.Op op, String literalValue) {
        switch (dataType) {
            case INT:
            case DATE:
                return buildIntFilter(colName, op, Integer.parseInt(literalValue));
            case BIGINT:
            case TIMESTAMP:
                return buildLongFilter(colName, op, Long.parseLong(literalValue));
            case FLOAT:
                return buildFloatFilter(colName, op, Float.parseFloat(literalValue));
            case DOUBLE:
                return buildDoubleFilter(colName, op, Double.parseDouble(literalValue));
            case BOOLEAN:
                return buildBooleanFilter(colName, op, Boolean.parseBoolean(literalValue));
            case VARCHAR:
                return buildBinaryFilter(colName, op, Binary.fromString(stripQuotes(literalValue)));
            default:
                return null;
        }
    }

    private static FilterPredicate buildIntFilter(String col, BinaryExpr.Op op, int val) {
        switch (op) {
            case EQ: return FilterApi.eq(FilterApi.intColumn(col), val);
            case NE: return FilterApi.notEq(FilterApi.intColumn(col), val);
            case LT: return FilterApi.lt(FilterApi.intColumn(col), val);
            case LE: return FilterApi.ltEq(FilterApi.intColumn(col), val);
            case GT: return FilterApi.gt(FilterApi.intColumn(col), val);
            case GE: return FilterApi.gtEq(FilterApi.intColumn(col), val);
            default: return null;
        }
    }

    private static FilterPredicate buildLongFilter(String col, BinaryExpr.Op op, long val) {
        switch (op) {
            case EQ: return FilterApi.eq(FilterApi.longColumn(col), val);
            case NE: return FilterApi.notEq(FilterApi.longColumn(col), val);
            case LT: return FilterApi.lt(FilterApi.longColumn(col), val);
            case LE: return FilterApi.ltEq(FilterApi.longColumn(col), val);
            case GT: return FilterApi.gt(FilterApi.longColumn(col), val);
            case GE: return FilterApi.gtEq(FilterApi.longColumn(col), val);
            default: return null;
        }
    }

    private static FilterPredicate buildFloatFilter(String col, BinaryExpr.Op op, float val) {
        switch (op) {
            case EQ: return FilterApi.eq(FilterApi.floatColumn(col), val);
            case NE: return FilterApi.notEq(FilterApi.floatColumn(col), val);
            case LT: return FilterApi.lt(FilterApi.floatColumn(col), val);
            case LE: return FilterApi.ltEq(FilterApi.floatColumn(col), val);
            case GT: return FilterApi.gt(FilterApi.floatColumn(col), val);
            case GE: return FilterApi.gtEq(FilterApi.floatColumn(col), val);
            default: return null;
        }
    }

    private static FilterPredicate buildDoubleFilter(String col, BinaryExpr.Op op, double val) {
        switch (op) {
            case EQ: return FilterApi.eq(FilterApi.doubleColumn(col), val);
            case NE: return FilterApi.notEq(FilterApi.doubleColumn(col), val);
            case LT: return FilterApi.lt(FilterApi.doubleColumn(col), val);
            case LE: return FilterApi.ltEq(FilterApi.doubleColumn(col), val);
            case GT: return FilterApi.gt(FilterApi.doubleColumn(col), val);
            case GE: return FilterApi.gtEq(FilterApi.doubleColumn(col), val);
            default: return null;
        }
    }

    private static FilterPredicate buildBooleanFilter(String col, BinaryExpr.Op op, boolean val) {
        switch (op) {
            case EQ: return FilterApi.eq(FilterApi.booleanColumn(col), val);
            case NE: return FilterApi.notEq(FilterApi.booleanColumn(col), val);
            default: return null;
        }
    }

    private static FilterPredicate buildBinaryFilter(String col, BinaryExpr.Op op, Binary val) {
        switch (op) {
            case EQ: return FilterApi.eq(FilterApi.binaryColumn(col), val);
            case NE: return FilterApi.notEq(FilterApi.binaryColumn(col), val);
            case LT: return FilterApi.lt(FilterApi.binaryColumn(col), val);
            case LE: return FilterApi.ltEq(FilterApi.binaryColumn(col), val);
            case GT: return FilterApi.gt(FilterApi.binaryColumn(col), val);
            case GE: return FilterApi.gtEq(FilterApi.binaryColumn(col), val);
            default: return null;
        }
    }

    private static BinaryExpr.Op reverseOp(BinaryExpr.Op op) {
        switch (op) {
            case LT: return BinaryExpr.Op.GT;
            case LE: return BinaryExpr.Op.GE;
            case GT: return BinaryExpr.Op.LT;
            case GE: return BinaryExpr.Op.LE;
            default: return op;
        }
    }
}
