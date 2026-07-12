package io.github.xinfra.lab.adb.common.expr;

public class LikeExpr extends Expr {

    private final Expr operand;
    private final Expr pattern;
    private final boolean notLike;

    public LikeExpr(Expr operand, Expr pattern, boolean notLike) {
        this.operand = operand;
        this.pattern = pattern;
        this.notLike = notLike;
    }

    public Expr getOperand() { return operand; }
    public Expr getPattern() { return pattern; }
    public boolean isNotLike() { return notLike; }

    @Override
    public String toString() {
        return operand + (notLike ? " NOT LIKE " : " LIKE ") + pattern;
    }
}
