package io.github.xinfra.lab.adb.common.expr;

public class LiteralExpr extends Expr {

    private final String value;

    public LiteralExpr(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public boolean isNull() {
        return value == null;
    }

    @Override
    public String toString() {
        return value != null ? value : "NULL";
    }
}
