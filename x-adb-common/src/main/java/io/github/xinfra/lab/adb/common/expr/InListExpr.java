package io.github.xinfra.lab.adb.common.expr;

import java.util.Collections;
import java.util.List;

public class InListExpr extends Expr {

    private final Expr operand;
    private final List<Expr> values;
    private final boolean notIn;

    public InListExpr(Expr operand, List<Expr> values, boolean notIn) {
        this.operand = operand;
        this.values = Collections.unmodifiableList(values);
        this.notIn = notIn;
    }

    public Expr getOperand() { return operand; }
    public List<Expr> getValues() { return values; }
    public boolean isNotIn() { return notIn; }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(operand);
        if (notIn) sb.append(" NOT");
        sb.append(" IN (");
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append(values.get(i));
        }
        sb.append(")");
        return sb.toString();
    }
}
