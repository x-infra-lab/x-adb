package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.List;

public class AggregateNode extends PlanNode {

    private final List<Expr> groupByExprs;
    private final List<ParsedStatement.SelectItem> selectItems;

    public AggregateNode(PlanNode child, List<Expr> groupByExprs,
                         List<ParsedStatement.SelectItem> selectItems) {
        super(child);
        this.groupByExprs = groupByExprs;
        this.selectItems = selectItems;
    }

    public List<Expr> getGroupByExprs() { return groupByExprs; }
    public List<ParsedStatement.SelectItem> getSelectItems() { return selectItems; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("AGGREGATE");
        if (groupByExprs != null && !groupByExprs.isEmpty()) {
            sb.append(" [groupBy=").append(groupByExprs).append("]");
        }
        sb.append("\n");
        sb.append(getChild(0).explain(indent + 1));
        return sb.toString();
    }
}
