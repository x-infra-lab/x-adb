package io.github.xinfra.lab.adb.common.expr;

public class IsNullExpr extends Expr {

    private final Expr operand;
    private final boolean notNull;

    public IsNullExpr(Expr operand, boolean notNull) {
        this.operand = operand;
        this.notNull = notNull;
    }

    public Expr getOperand() {
        return operand;
    }

    public boolean isNotNull() {
        return notNull;
    }

    @Override
    public String toString() {
        return operand + (notNull ? " IS NOT NULL" : " IS NULL");
    }
}
