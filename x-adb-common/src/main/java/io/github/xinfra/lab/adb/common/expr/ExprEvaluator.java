package io.github.xinfra.lab.adb.common.expr;

import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;

public final class ExprEvaluator {

    private ExprEvaluator() {
    }

    public static ColumnVector evaluate(Expr expr, ColumnBatch batch, TableSchema schema) {
        int rowCount = batch.getRowCount();

        if (expr instanceof ColumnRef) {
            int colIdx = schema.getColumnIndex(((ColumnRef) expr).getColumnName());
            return batch.getColumn(colIdx);
        } else if (expr instanceof LiteralExpr) {
            return evaluateLiteral((LiteralExpr) expr, rowCount);
        } else if (expr instanceof BinaryExpr) {
            return evaluateBinary((BinaryExpr) expr, batch, schema);
        } else if (expr instanceof UnaryExpr) {
            return evaluateUnary((UnaryExpr) expr, batch, schema);
        } else if (expr instanceof IsNullExpr) {
            return evaluateIsNull((IsNullExpr) expr, batch, schema);
        } else if (expr instanceof InListExpr) {
            return evaluateInList((InListExpr) expr, batch, schema);
        } else if (expr instanceof LikeExpr) {
            return evaluateLike((LikeExpr) expr, batch, schema);
        } else if (expr instanceof CaseExpr) {
            return evaluateCase((CaseExpr) expr, batch, schema);
        } else if (expr instanceof CastExpr) {
            return evaluateCast((CastExpr) expr, batch, schema);
        }
        throw new UnsupportedOperationException("Cannot evaluate: " + expr.getClass().getSimpleName());
    }

    private static ColumnVector evaluateLiteral(LiteralExpr literal, int rowCount) {
        if (literal.isNull()) {
            ColumnVector vec = VectorFactory.create(DataType.VARCHAR, rowCount);
            for (int i = 0; i < rowCount; i++) vec.appendNull();
            return vec;
        }

        String value = literal.getValue();
        DataType type = inferLiteralType(value);
        ColumnVector vec = VectorFactory.create(type, rowCount);
        for (int i = 0; i < rowCount; i++) {
            appendLiteral(vec, type, value);
        }
        return vec;
    }

    private static DataType inferLiteralType(String value) {
        if (value.startsWith("'") && value.endsWith("'")) return DataType.VARCHAR;
        if (value.contains(".")) return DataType.DOUBLE;
        try {
            long v = Long.parseLong(value);
            return (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) ? DataType.INT : DataType.BIGINT;
        } catch (NumberFormatException e) {
            return DataType.VARCHAR;
        }
    }

    private static void appendLiteral(ColumnVector vec, DataType type, String value) {
        switch (type) {
            case INT:
                vec.appendInt(Integer.parseInt(value));
                break;
            case BIGINT:
                vec.appendLong(Long.parseLong(value));
                break;
            case DOUBLE:
                vec.appendDouble(Double.parseDouble(value));
                break;
            case VARCHAR:
                String s = value;
                if (s.startsWith("'") && s.endsWith("'") && s.length() >= 2) {
                    s = s.substring(1, s.length() - 1);
                }
                vec.appendString(s);
                break;
            default:
                vec.appendString(value);
        }
    }

    private static ColumnVector evaluateBinary(BinaryExpr expr, ColumnBatch batch, TableSchema schema) {
        ColumnVector left = evaluate(expr.getLeft(), batch, schema);
        ColumnVector right = evaluate(expr.getRight(), batch, schema);
        int rowCount = batch.getRowCount();
        BinaryExpr.Op op = expr.getOp();

        switch (op) {
            case AND:
            case OR:
                return evalLogical(left, right, rowCount, op);
            case EQ: case NE: case LT: case LE: case GT: case GE:
                return evalComparison(left, right, rowCount, op);
            case ADD: case SUB: case MUL: case DIV:
                return evalArithmetic(left, right, rowCount, op);
            default:
                throw new UnsupportedOperationException("Unsupported op: " + op);
        }
    }

    private static ColumnVector evalLogical(ColumnVector left, ColumnVector right,
                                            int rowCount, BinaryExpr.Op op) {
        ColumnVector result = VectorFactory.create(DataType.BOOLEAN, rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (left.isNull(i) || right.isNull(i)) {
                result.appendBoolean(op == BinaryExpr.Op.OR
                        && ((left.isNull(i) ? false : toBool(left, i))
                        || (right.isNull(i) ? false : toBool(right, i))));
            } else {
                boolean l = toBool(left, i), r = toBool(right, i);
                result.appendBoolean(op == BinaryExpr.Op.AND ? l && r : l || r);
            }
        }
        return result;
    }

    private static boolean toBool(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case BOOLEAN:
                return vec.getBoolean(row);
            case INT:
            case DATE:
                return vec.getInt(row) != 0;
            case BIGINT:
            case TIMESTAMP:
                return vec.getLong(row) != 0;
            case FLOAT:
                return vec.getFloat(row) != 0;
            case DOUBLE:
                return vec.getDouble(row) != 0;
            case VARCHAR:
                String s = vec.getString(row);
                return s != null && !s.isEmpty();
            default:
                return false;
        }
    }

    private static ColumnVector evalComparison(ColumnVector left, ColumnVector right,
                                               int rowCount, BinaryExpr.Op op) {
        ColumnVector result = VectorFactory.create(DataType.BOOLEAN, rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (left.isNull(i) || right.isNull(i)) {
                result.appendBoolean(false);
                continue;
            }
            int cmp = compareValues(left, right, i);
            boolean match;
            switch (op) {
                case EQ: match = cmp == 0; break;
                case NE: match = cmp != 0; break;
                case LT: match = cmp < 0; break;
                case LE: match = cmp <= 0; break;
                case GT: match = cmp > 0; break;
                case GE: match = cmp >= 0; break;
                default: throw new IllegalStateException("Not a comparison: " + op);
            }
            result.appendBoolean(match);
        }
        return result;
    }

    private static int compareValues(ColumnVector left, ColumnVector right, int row) {
        DataType lt = left.getDataType(), rt = right.getDataType();
        if (lt.isNumeric() || rt.isNumeric()) {
            return Double.compare(toDouble(left, lt, row), toDouble(right, rt, row));
        }
        return toString(left, lt, row).compareTo(toString(right, rt, row));
    }

    private static double toDouble(ColumnVector vec, DataType type, int row) {
        switch (type) {
            case BOOLEAN: return vec.getBoolean(row) ? 1.0 : 0.0;
            case INT: case DATE: return vec.getInt(row);
            case BIGINT: case TIMESTAMP: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return Double.parseDouble(vec.getString(row));
            default: throw new UnsupportedOperationException("Cannot convert to double: " + type);
        }
    }

    private static String toString(ColumnVector vec, DataType type, int row) {
        switch (type) {
            case INT: case DATE: return String.valueOf(vec.getInt(row));
            case BIGINT: case TIMESTAMP: return String.valueOf(vec.getLong(row));
            case FLOAT: return String.valueOf(vec.getFloat(row));
            case DOUBLE: return String.valueOf(vec.getDouble(row));
            case VARCHAR: return vec.getString(row);
            case BOOLEAN: return String.valueOf(vec.getBoolean(row));
            default: throw new UnsupportedOperationException("Cannot convert to string: " + type);
        }
    }

    private static ColumnVector evalArithmetic(ColumnVector left, ColumnVector right,
                                               int rowCount, BinaryExpr.Op op) {
        DataType resultType = promoteType(left.getDataType(), right.getDataType());
        ColumnVector result = VectorFactory.create(resultType, rowCount);

        for (int i = 0; i < rowCount; i++) {
            if (left.isNull(i) || right.isNull(i)) {
                result.appendNull();
                continue;
            }
            double l = toDouble(left, left.getDataType(), i);
            double r = toDouble(right, right.getDataType(), i);
            double value;
            switch (op) {
                case ADD: value = l + r; break;
                case SUB: value = l - r; break;
                case MUL: value = l * r; break;
                case DIV:
                    if (r == 0) { result.appendNull(); continue; }
                    value = l / r;
                    break;
                default: throw new IllegalStateException("Not arithmetic: " + op);
            }
            appendNumeric(result, resultType, value);
        }
        return result;
    }

    private static DataType promoteType(DataType a, DataType b) {
        if (a == DataType.DOUBLE || b == DataType.DOUBLE) return DataType.DOUBLE;
        if (a == DataType.FLOAT || b == DataType.FLOAT) return DataType.DOUBLE;
        if (a == DataType.BIGINT || b == DataType.BIGINT) return DataType.BIGINT;
        return DataType.INT;
    }

    private static void appendNumeric(ColumnVector vec, DataType type, double value) {
        switch (type) {
            case INT: vec.appendInt((int) value); break;
            case BIGINT: vec.appendLong((long) value); break;
            default: vec.appendDouble(value);
        }
    }

    private static ColumnVector evaluateUnary(UnaryExpr expr, ColumnBatch batch, TableSchema schema) {
        ColumnVector operand = evaluate(expr.getOperand(), batch, schema);
        int rowCount = batch.getRowCount();

        switch (expr.getOp()) {
            case NOT: {
                ColumnVector result = VectorFactory.create(DataType.BOOLEAN, rowCount);
                for (int i = 0; i < rowCount; i++) {
                    if (operand.isNull(i)) result.appendNull();
                    else result.appendBoolean(!operand.getBoolean(i));
                }
                return result;
            }
            case MINUS: {
                DataType type = operand.getDataType();
                ColumnVector result = VectorFactory.create(type, rowCount);
                for (int i = 0; i < rowCount; i++) {
                    if (operand.isNull(i)) { result.appendNull(); continue; }
                    switch (type) {
                        case INT: case DATE: result.appendInt(-operand.getInt(i)); break;
                        case BIGINT: case TIMESTAMP: result.appendLong(-operand.getLong(i)); break;
                        case FLOAT: result.appendFloat(-operand.getFloat(i)); break;
                        case DOUBLE: result.appendDouble(-operand.getDouble(i)); break;
                        default: throw new UnsupportedOperationException("Cannot negate: " + type);
                    }
                }
                return result;
            }
            default:
                throw new UnsupportedOperationException("Unsupported unary op: " + expr.getOp());
        }
    }

    private static ColumnVector evaluateIsNull(IsNullExpr expr, ColumnBatch batch, TableSchema schema) {
        ColumnVector operand = evaluate(expr.getOperand(), batch, schema);
        int rowCount = batch.getRowCount();
        ColumnVector result = VectorFactory.create(DataType.BOOLEAN, rowCount);
        for (int i = 0; i < rowCount; i++) {
            boolean isNull = operand.isNull(i);
            result.appendBoolean(expr.isNotNull() ? !isNull : isNull);
        }
        return result;
    }

    private static ColumnVector evaluateInList(InListExpr expr, ColumnBatch batch, TableSchema schema) {
        ColumnVector operand = evaluate(expr.getOperand(), batch, schema);
        int rowCount = batch.getRowCount();
        java.util.List<ColumnVector> valueVecs = new java.util.ArrayList<>();
        for (Expr v : expr.getValues()) {
            valueVecs.add(evaluate(v, batch, schema));
        }
        ColumnVector result = VectorFactory.create(DataType.BOOLEAN, rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (operand.isNull(i)) {
                result.appendBoolean(false);
                continue;
            }
            boolean found = false;
            for (ColumnVector valVec : valueVecs) {
                if (!valVec.isNull(i) && compareValuesAt(operand, valVec, i) == 0) {
                    found = true;
                    break;
                }
            }
            result.appendBoolean(expr.isNotIn() != found);
        }
        return result;
    }

    private static int compareValuesAt(ColumnVector left, ColumnVector right, int row) {
        DataType lt = left.getDataType(), rt = right.getDataType();
        if (lt.isNumeric() || rt.isNumeric()) {
            return Double.compare(toDouble(left, lt, row), toDouble(right, rt, row));
        }
        return toString(left, lt, row).compareTo(toString(right, rt, row));
    }

    private static ColumnVector evaluateLike(LikeExpr expr, ColumnBatch batch, TableSchema schema) {
        ColumnVector operand = evaluate(expr.getOperand(), batch, schema);
        ColumnVector pattern = evaluate(expr.getPattern(), batch, schema);
        int rowCount = batch.getRowCount();
        ColumnVector result = VectorFactory.create(DataType.BOOLEAN, rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (operand.isNull(i) || pattern.isNull(i)) {
                result.appendBoolean(false);
                continue;
            }
            String str = toString(operand, operand.getDataType(), i);
            String pat = toString(pattern, pattern.getDataType(), i);
            if (pat.startsWith("'") && pat.endsWith("'") && pat.length() >= 2) {
                pat = pat.substring(1, pat.length() - 1);
            }
            boolean matches = likeMatch(str, pat);
            result.appendBoolean(expr.isNotLike() != matches);
        }
        return result;
    }

    private static boolean likeMatch(String str, String pattern) {
        String regex = "^" + pattern
                .replace("\\", "\\\\")
                .replace(".", "\\.")
                .replace("^", "\\^")
                .replace("$", "\\$")
                .replace("[", "\\[")
                .replace("]", "\\]")
                .replace("(", "\\(")
                .replace(")", "\\)")
                .replace("{", "\\{")
                .replace("}", "\\}")
                .replace("+", "\\+")
                .replace("?", "\\?")
                .replace("|", "\\|")
                .replace("%", ".*")
                .replace("_", ".") + "$";
        return str.matches(regex);
    }

    private static ColumnVector evaluateCase(CaseExpr expr, ColumnBatch batch, TableSchema schema) {
        int rowCount = batch.getRowCount();
        java.util.List<ColumnVector> condVecs = new java.util.ArrayList<>();
        java.util.List<ColumnVector> resultVecs = new java.util.ArrayList<>();
        for (CaseExpr.WhenClause wc : expr.getWhenClauses()) {
            condVecs.add(evaluate(wc.getCondition(), batch, schema));
            resultVecs.add(evaluate(wc.getResult(), batch, schema));
        }
        ColumnVector elseVec = expr.getElseResult() != null
                ? evaluate(expr.getElseResult(), batch, schema) : null;

        DataType outType = resultVecs.get(0).getDataType();
        ColumnVector result = VectorFactory.create(outType, rowCount);
        for (int i = 0; i < rowCount; i++) {
            boolean matched = false;
            for (int w = 0; w < condVecs.size(); w++) {
                ColumnVector cond = condVecs.get(w);
                if (!cond.isNull(i) && toBool(cond, i)) {
                    copyValue(resultVecs.get(w), i, result);
                    matched = true;
                    break;
                }
            }
            if (!matched) {
                if (elseVec != null) {
                    copyValue(elseVec, i, result);
                } else {
                    result.appendNull();
                }
            }
        }
        return result;
    }

    private static void copyValue(ColumnVector src, int row, ColumnVector dest) {
        if (src.isNull(row)) {
            dest.appendNull();
            return;
        }
        DataType srcType = src.getDataType();
        DataType destType = dest.getDataType();
        if (destType == DataType.VARCHAR) {
            dest.appendString(toString(src, srcType, row));
        } else if (destType == DataType.INT || destType == DataType.DATE) {
            dest.appendInt((int) toDouble(src, srcType, row));
        } else if (destType == DataType.BIGINT || destType == DataType.TIMESTAMP) {
            dest.appendLong((long) toDouble(src, srcType, row));
        } else if (destType == DataType.DOUBLE) {
            dest.appendDouble(toDouble(src, srcType, row));
        } else if (destType == DataType.FLOAT) {
            dest.appendFloat((float) toDouble(src, srcType, row));
        } else if (destType == DataType.BOOLEAN) {
            dest.appendBoolean(toBool(src, row));
        } else {
            dest.appendString(toString(src, srcType, row));
        }
    }

    private static ColumnVector evaluateCast(CastExpr expr, ColumnBatch batch, TableSchema schema) {
        ColumnVector operand = evaluate(expr.getOperand(), batch, schema);
        int rowCount = batch.getRowCount();
        DataType targetType = expr.getTargetType();
        ColumnVector result = VectorFactory.create(targetType, rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (operand.isNull(i)) {
                result.appendNull();
                continue;
            }
            try {
                switch (targetType) {
                    case VARCHAR:
                        result.appendString(toString(operand, operand.getDataType(), i));
                        break;
                    case INT:
                        result.appendInt((int) toDouble(operand, operand.getDataType(), i));
                        break;
                    case BIGINT:
                        result.appendLong((long) toDouble(operand, operand.getDataType(), i));
                        break;
                    case FLOAT:
                        result.appendFloat((float) toDouble(operand, operand.getDataType(), i));
                        break;
                    case DOUBLE:
                        result.appendDouble(toDouble(operand, operand.getDataType(), i));
                        break;
                    case BOOLEAN:
                        result.appendBoolean(toBool(operand, i));
                        break;
                    default:
                        result.appendString(toString(operand, operand.getDataType(), i));
                }
            } catch (Exception e) {
                result.appendNull();
            }
        }
        return result;
    }
}
