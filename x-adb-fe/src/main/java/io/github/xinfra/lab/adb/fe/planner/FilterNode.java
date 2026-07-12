package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.expr.Expr;

public class FilterNode extends PlanNode {

    private Expr predicate;

    public FilterNode(PlanNode child, Expr predicate) {
        super(child);
        this.predicate = predicate;
    }

    public Expr getPredicate() { return predicate; }
    public void setPredicate(Expr predicate) { this.predicate = predicate; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("FILTER [").append(predicate).append("]\n");
        sb.append(getChild(0).explain(indent + 1));
        return sb.toString();
    }
}
