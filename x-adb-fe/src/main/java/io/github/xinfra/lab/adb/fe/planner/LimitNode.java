package io.github.xinfra.lab.adb.fe.planner;

public class LimitNode extends PlanNode {

    private final long limit;
    private final long offset;

    public LimitNode(PlanNode child, long limit, long offset) {
        super(child);
        this.limit = limit;
        this.offset = offset;
    }

    public long getLimit() { return limit; }
    public long getOffset() { return offset; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("LIMIT ").append(limit);
        if (offset > 0) sb.append(" OFFSET ").append(offset);
        sb.append("\n");
        sb.append(getChild(0).explain(indent + 1));
        return sb.toString();
    }
}
