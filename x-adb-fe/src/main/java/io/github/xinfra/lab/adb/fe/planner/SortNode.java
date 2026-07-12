package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.List;

public class SortNode extends PlanNode {

    private final List<ParsedStatement.OrderByElement> orderByElements;

    public SortNode(PlanNode child, List<ParsedStatement.OrderByElement> orderByElements) {
        super(child);
        this.orderByElements = orderByElements;
    }

    public List<ParsedStatement.OrderByElement> getOrderByElements() { return orderByElements; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("SORT [").append(orderByElements.size()).append(" keys]\n");
        sb.append(getChild(0).explain(indent + 1));
        return sb.toString();
    }
}
