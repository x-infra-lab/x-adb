package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.schema.TableSchema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public abstract class PlanNode {

    protected final List<PlanNode> children;
    protected TableSchema outputSchema;

    protected PlanNode() {
        this.children = new ArrayList<>();
    }

    protected PlanNode(PlanNode child) {
        this.children = new ArrayList<>();
        this.children.add(child);
    }

    protected PlanNode(PlanNode left, PlanNode right) {
        this.children = new ArrayList<>();
        this.children.add(left);
        this.children.add(right);
    }

    public List<PlanNode> getChildren() {
        return Collections.unmodifiableList(children);
    }

    public PlanNode getChild(int index) {
        return children.get(index);
    }

    public void setChild(int index, PlanNode child) {
        children.set(index, child);
    }

    public int getChildCount() {
        return children.size();
    }

    public TableSchema getOutputSchema() {
        if (outputSchema != null) return outputSchema;
        if (children.size() == 1) return children.get(0).getOutputSchema();
        return null;
    }

    public void setOutputSchema(TableSchema outputSchema) {
        this.outputSchema = outputSchema;
    }

    public abstract String explain(int indent);

    protected String indent(int level) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < level; i++) sb.append("  ");
        return sb.toString();
    }
}
