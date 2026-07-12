package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;

public class JoinNode extends PlanNode {

    public enum JoinType {
        INNER, LEFT, RIGHT
    }

    public enum JoinDistributionType {
        BROADCAST, SHUFFLE, COLOCATE
    }

    private final JoinType joinType;
    private final Expr onCondition;
    private JoinDistributionType distributionType = JoinDistributionType.BROADCAST;
    private boolean colocateJoin;

    public JoinNode(PlanNode left, PlanNode right, JoinType joinType, Expr onCondition) {
        super(left, right);
        this.joinType = joinType;
        this.onCondition = onCondition;
    }

    public JoinType getJoinType() { return joinType; }
    public Expr getOnCondition() { return onCondition; }
    public PlanNode getLeft() { return getChild(0); }
    public PlanNode getRight() { return getChild(1); }

    public JoinDistributionType getDistributionType() { return distributionType; }
    public void setDistributionType(JoinDistributionType type) { this.distributionType = type; }
    public boolean isColocateJoin() { return colocateJoin; }
    public void setColocateJoin(boolean colocateJoin) { this.colocateJoin = colocateJoin; }

    public void computeOutputSchema() {
        TableSchema leftSchema = getLeft().getOutputSchema();
        TableSchema rightSchema = getRight().getOutputSchema();
        TableSchema.Builder builder = TableSchema.builder();
        for (int i = 0; i < leftSchema.getColumnCount(); i++) {
            builder.addColumn(leftSchema.getColumn(i));
        }
        for (int i = 0; i < rightSchema.getColumnCount(); i++) {
            builder.addColumn(rightSchema.getColumn(i));
        }
        this.outputSchema = builder.build();
    }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append(joinType).append(" JOIN");
        if (onCondition != null) sb.append(" ON ").append(onCondition);
        sb.append("\n");
        sb.append(getLeft().explain(indent + 1)).append("\n");
        sb.append(getRight().explain(indent + 1));
        return sb.toString();
    }
}
