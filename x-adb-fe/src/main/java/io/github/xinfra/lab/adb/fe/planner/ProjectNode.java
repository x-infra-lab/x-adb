package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.List;

public class ProjectNode extends PlanNode {

    private final List<ParsedStatement.SelectItem> projections;

    public ProjectNode(PlanNode child, List<ParsedStatement.SelectItem> projections) {
        super(child);
        this.projections = projections;
    }

    public List<ParsedStatement.SelectItem> getProjections() { return projections; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("PROJECT [").append(projections.size()).append(" items]\n");
        sb.append(getChild(0).explain(indent + 1));
        return sb.toString();
    }
}
