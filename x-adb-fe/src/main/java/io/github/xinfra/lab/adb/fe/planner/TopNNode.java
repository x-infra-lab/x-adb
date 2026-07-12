package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.List;

public class TopNNode extends PlanNode {

    private final List<ParsedStatement.OrderByElement> orderByElements;
    private final long limit;
    private final long offset;

    public TopNNode(PlanNode child, List<ParsedStatement.OrderByElement> orderByElements,
                    long limit, long offset) {
        super(child);
        this.orderByElements = orderByElements;
        this.limit = limit;
        this.offset = offset;
    }

    public List<ParsedStatement.OrderByElement> getOrderByElements() { return orderByElements; }
    public long getLimit() { return limit; }
    public long getOffset() { return offset; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("TOPN [").append(orderByElements.size())
                .append(" keys, limit=").append(limit);
        if (offset > 0) sb.append(", offset=").append(offset);
        sb.append("]\n");
        sb.append(getChild(0).explain(indent + 1));
        return sb.toString();
    }
}
