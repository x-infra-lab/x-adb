package io.github.xinfra.lab.adb.fe.planner;

import java.util.List;

public class UnionNode extends PlanNode {

    public UnionNode(List<PlanNode> children) {
        super();
        this.children.addAll(children);
        this.outputSchema = children.get(0).getOutputSchema();
    }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("UNION ALL\n");
        for (PlanNode child : children) {
            sb.append(child.explain(indent + 1));
        }
        return sb.toString();
    }
}
