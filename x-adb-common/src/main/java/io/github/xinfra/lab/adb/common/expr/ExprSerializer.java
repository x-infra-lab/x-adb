package io.github.xinfra.lab.adb.common.expr;

import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.protocol.PBinaryExpr;
import io.github.xinfra.lab.adb.protocol.PBinaryOp;
import io.github.xinfra.lab.adb.protocol.PCaseExpr;
import io.github.xinfra.lab.adb.protocol.PCastExpr;
import io.github.xinfra.lab.adb.protocol.PColumnRef;
import io.github.xinfra.lab.adb.protocol.PDataType;
import io.github.xinfra.lab.adb.protocol.PExpr;
import io.github.xinfra.lab.adb.protocol.PFunctionCallExpr;
import io.github.xinfra.lab.adb.protocol.PInListExpr;
import io.github.xinfra.lab.adb.protocol.PIsNullExpr;
import io.github.xinfra.lab.adb.protocol.PLikeExpr;
import io.github.xinfra.lab.adb.protocol.PLiteral;
import io.github.xinfra.lab.adb.protocol.PUnaryExpr;
import io.github.xinfra.lab.adb.protocol.PUnaryOp;
import io.github.xinfra.lab.adb.protocol.PWhenClause;

import java.util.ArrayList;
import java.util.List;

public final class ExprSerializer {

    private ExprSerializer() {
    }

    public static PExpr serialize(Expr expr) {
        if (expr instanceof ColumnRef) {
            ColumnRef ref = (ColumnRef) expr;
            PColumnRef.Builder b = PColumnRef.newBuilder()
                    .setColumnName(ref.getColumnName());
            if (ref.getTableName() != null) {
                b.setTableName(ref.getTableName());
            }
            return PExpr.newBuilder().setColumnRef(b).build();
        } else if (expr instanceof LiteralExpr) {
            LiteralExpr lit = (LiteralExpr) expr;
            PLiteral.Builder b = PLiteral.newBuilder().setIsNull(lit.isNull());
            if (!lit.isNull()) {
                b.setValue(lit.getValue());
            }
            return PExpr.newBuilder().setLiteral(b).build();
        } else if (expr instanceof BinaryExpr) {
            BinaryExpr bin = (BinaryExpr) expr;
            PBinaryExpr pb = PBinaryExpr.newBuilder()
                    .setOp(toBinaryOp(bin.getOp()))
                    .setLeft(serialize(bin.getLeft()))
                    .setRight(serialize(bin.getRight()))
                    .build();
            return PExpr.newBuilder().setBinaryExpr(pb).build();
        } else if (expr instanceof UnaryExpr) {
            UnaryExpr un = (UnaryExpr) expr;
            PUnaryExpr pu = PUnaryExpr.newBuilder()
                    .setOp(toUnaryOp(un.getOp()))
                    .setOperand(serialize(un.getOperand()))
                    .build();
            return PExpr.newBuilder().setUnaryExpr(pu).build();
        } else if (expr instanceof IsNullExpr) {
            IsNullExpr isn = (IsNullExpr) expr;
            PIsNullExpr pi = PIsNullExpr.newBuilder()
                    .setOperand(serialize(isn.getOperand()))
                    .setNotNull(isn.isNotNull())
                    .build();
            return PExpr.newBuilder().setIsNullExpr(pi).build();
        } else if (expr instanceof FunctionCallExpr) {
            FunctionCallExpr fn = (FunctionCallExpr) expr;
            PFunctionCallExpr.Builder fb = PFunctionCallExpr.newBuilder()
                    .setFunctionName(fn.getFunctionName())
                    .setIsStar(fn.isStar());
            for (Expr arg : fn.getArgs()) {
                fb.addArgs(serialize(arg));
            }
            return PExpr.newBuilder().setFunctionCall(fb).build();
        } else if (expr instanceof InListExpr) {
            InListExpr in = (InListExpr) expr;
            PInListExpr.Builder b = PInListExpr.newBuilder()
                    .setOperand(serialize(in.getOperand()))
                    .setNotIn(in.isNotIn());
            for (Expr v : in.getValues()) {
                b.addValues(serialize(v));
            }
            return PExpr.newBuilder().setInListExpr(b).build();
        } else if (expr instanceof LikeExpr) {
            LikeExpr like = (LikeExpr) expr;
            PLikeExpr pl = PLikeExpr.newBuilder()
                    .setOperand(serialize(like.getOperand()))
                    .setPattern(serialize(like.getPattern()))
                    .setNotLike(like.isNotLike())
                    .build();
            return PExpr.newBuilder().setLikeExpr(pl).build();
        } else if (expr instanceof CaseExpr) {
            CaseExpr ce = (CaseExpr) expr;
            PCaseExpr.Builder b = PCaseExpr.newBuilder();
            for (CaseExpr.WhenClause wc : ce.getWhenClauses()) {
                b.addWhenClauses(PWhenClause.newBuilder()
                        .setCondition(serialize(wc.getCondition()))
                        .setResult(serialize(wc.getResult())));
            }
            if (ce.getElseResult() != null) {
                b.setElseResult(serialize(ce.getElseResult()));
            }
            return PExpr.newBuilder().setCaseExpr(b).build();
        } else if (expr instanceof CastExpr) {
            CastExpr cast = (CastExpr) expr;
            PCastExpr pc = PCastExpr.newBuilder()
                    .setOperand(serialize(cast.getOperand()))
                    .setTargetType(toProtoDataType(cast.getTargetType()))
                    .build();
            return PExpr.newBuilder().setCastExpr(pc).build();
        }
        throw new UnsupportedOperationException("Cannot serialize: " + expr.getClass().getSimpleName());
    }

    public static Expr deserialize(PExpr pExpr) {
        switch (pExpr.getExprCase()) {
            case COLUMN_REF: {
                PColumnRef ref = pExpr.getColumnRef();
                String tableName = ref.getTableName().isEmpty() ? null : ref.getTableName();
                return new ColumnRef(tableName, ref.getColumnName());
            }
            case LITERAL: {
                PLiteral lit = pExpr.getLiteral();
                if (lit.getIsNull()) {
                    return new LiteralExpr(null);
                }
                return new LiteralExpr(lit.getValue());
            }
            case BINARY_EXPR: {
                PBinaryExpr bin = pExpr.getBinaryExpr();
                return new BinaryExpr(
                        fromBinaryOp(bin.getOp()),
                        deserialize(bin.getLeft()),
                        deserialize(bin.getRight())
                );
            }
            case UNARY_EXPR: {
                PUnaryExpr un = pExpr.getUnaryExpr();
                return new UnaryExpr(
                        fromUnaryOp(un.getOp()),
                        deserialize(un.getOperand())
                );
            }
            case IS_NULL_EXPR: {
                PIsNullExpr isn = pExpr.getIsNullExpr();
                return new IsNullExpr(deserialize(isn.getOperand()), isn.getNotNull());
            }
            case FUNCTION_CALL: {
                PFunctionCallExpr fn = pExpr.getFunctionCall();
                if (fn.getIsStar()) {
                    return new FunctionCallExpr(fn.getFunctionName(), true);
                }
                List<Expr> args = new ArrayList<>(fn.getArgsCount());
                for (PExpr arg : fn.getArgsList()) {
                    args.add(deserialize(arg));
                }
                return new FunctionCallExpr(fn.getFunctionName(), args);
            }
            case IN_LIST_EXPR: {
                PInListExpr in = pExpr.getInListExpr();
                List<Expr> values = new ArrayList<>(in.getValuesCount());
                for (PExpr v : in.getValuesList()) {
                    values.add(deserialize(v));
                }
                return new InListExpr(deserialize(in.getOperand()), values, in.getNotIn());
            }
            case LIKE_EXPR: {
                PLikeExpr like = pExpr.getLikeExpr();
                return new LikeExpr(deserialize(like.getOperand()),
                        deserialize(like.getPattern()), like.getNotLike());
            }
            case CASE_EXPR: {
                PCaseExpr ce = pExpr.getCaseExpr();
                List<CaseExpr.WhenClause> clauses = new ArrayList<>(ce.getWhenClausesCount());
                for (PWhenClause wc : ce.getWhenClausesList()) {
                    clauses.add(new CaseExpr.WhenClause(
                            deserialize(wc.getCondition()),
                            deserialize(wc.getResult())));
                }
                Expr elseResult = ce.hasElseResult() ? deserialize(ce.getElseResult()) : null;
                return new CaseExpr(clauses, elseResult);
            }
            case CAST_EXPR: {
                PCastExpr cast = pExpr.getCastExpr();
                return new CastExpr(deserialize(cast.getOperand()),
                        fromProtoDataType(cast.getTargetType()));
            }
            default:
                throw new UnsupportedOperationException("Cannot deserialize: " + pExpr.getExprCase());
        }
    }

    private static PBinaryOp toBinaryOp(BinaryExpr.Op op) {
        switch (op) {
            case ADD: return PBinaryOp.P_ADD;
            case SUB: return PBinaryOp.P_SUB;
            case MUL: return PBinaryOp.P_MUL;
            case DIV: return PBinaryOp.P_DIV;
            case EQ: return PBinaryOp.P_EQ;
            case NE: return PBinaryOp.P_NE;
            case LT: return PBinaryOp.P_LT;
            case LE: return PBinaryOp.P_LE;
            case GT: return PBinaryOp.P_GT;
            case GE: return PBinaryOp.P_GE;
            case AND: return PBinaryOp.P_AND;
            case OR: return PBinaryOp.P_OR;
            default: throw new IllegalArgumentException("Unknown op: " + op);
        }
    }

    private static BinaryExpr.Op fromBinaryOp(PBinaryOp op) {
        switch (op) {
            case P_ADD: return BinaryExpr.Op.ADD;
            case P_SUB: return BinaryExpr.Op.SUB;
            case P_MUL: return BinaryExpr.Op.MUL;
            case P_DIV: return BinaryExpr.Op.DIV;
            case P_EQ: return BinaryExpr.Op.EQ;
            case P_NE: return BinaryExpr.Op.NE;
            case P_LT: return BinaryExpr.Op.LT;
            case P_LE: return BinaryExpr.Op.LE;
            case P_GT: return BinaryExpr.Op.GT;
            case P_GE: return BinaryExpr.Op.GE;
            case P_AND: return BinaryExpr.Op.AND;
            case P_OR: return BinaryExpr.Op.OR;
            default: throw new IllegalArgumentException("Unknown proto op: " + op);
        }
    }

    private static PUnaryOp toUnaryOp(UnaryExpr.Op op) {
        switch (op) {
            case NOT: return PUnaryOp.P_NOT;
            case MINUS: return PUnaryOp.P_MINUS;
            default: throw new IllegalArgumentException("Unknown op: " + op);
        }
    }

    private static UnaryExpr.Op fromUnaryOp(PUnaryOp op) {
        switch (op) {
            case P_NOT: return UnaryExpr.Op.NOT;
            case P_MINUS: return UnaryExpr.Op.MINUS;
            default: throw new IllegalArgumentException("Unknown proto op: " + op);
        }
    }

    private static PDataType toProtoDataType(DataType dt) {
        switch (dt) {
            case BOOLEAN: return PDataType.P_BOOLEAN;
            case INT: return PDataType.P_INT;
            case BIGINT: return PDataType.P_BIGINT;
            case FLOAT: return PDataType.P_FLOAT;
            case DOUBLE: return PDataType.P_DOUBLE;
            case VARCHAR: return PDataType.P_VARCHAR;
            case DATE: return PDataType.P_DATE;
            case TIMESTAMP: return PDataType.P_TIMESTAMP;
            case DECIMAL: return PDataType.P_DECIMAL;
            default: throw new IllegalArgumentException("Unknown type: " + dt);
        }
    }

    private static DataType fromProtoDataType(PDataType pdt) {
        switch (pdt) {
            case P_BOOLEAN: return DataType.BOOLEAN;
            case P_INT: return DataType.INT;
            case P_BIGINT: return DataType.BIGINT;
            case P_FLOAT: return DataType.FLOAT;
            case P_DOUBLE: return DataType.DOUBLE;
            case P_VARCHAR: return DataType.VARCHAR;
            case P_DATE: return DataType.DATE;
            case P_TIMESTAMP: return DataType.TIMESTAMP;
            case P_DECIMAL: return DataType.DECIMAL;
            default: return DataType.VARCHAR;
        }
    }
}
