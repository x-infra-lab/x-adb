package io.github.xinfra.lab.adb.common.expr;

import io.github.xinfra.lab.adb.common.type.DataType;

public class CastExpr extends Expr {

    private final Expr operand;
    private final DataType targetType;

    public CastExpr(Expr operand, DataType targetType) {
        this.operand = operand;
        this.targetType = targetType;
    }

    public Expr getOperand() { return operand; }
    public DataType getTargetType() { return targetType; }

    @Override
    public String toString() {
        return "CAST(" + operand + " AS " + targetType + ")";
    }
}
