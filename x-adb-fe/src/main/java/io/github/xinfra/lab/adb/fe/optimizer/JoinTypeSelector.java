package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.planner.JoinNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;

public class JoinTypeSelector implements OptimizerRule {

    private static final long BROADCAST_THRESHOLD_ROWS = 1_000_000;

    private final CostModel costModel;

    public JoinTypeSelector(CostModel costModel) {
        this.costModel = costModel;
    }

    @Override
    public PlanNode apply(PlanNode root) {
        return applyRecursive(root);
    }

    private PlanNode applyRecursive(PlanNode node) {
        for (int i = 0; i < node.getChildCount(); i++) {
            node.setChild(i, applyRecursive(node.getChild(i)));
        }

        if (node instanceof JoinNode) {
            JoinNode join = (JoinNode) node;
            selectDistributionType(join);
        }
        return node;
    }

    private void selectDistributionType(JoinNode join) {
        if (join.getDistributionType() == JoinNode.JoinDistributionType.COLOCATE) {
            return;
        }

        long rightRows = costModel.estimateRowCount(join.getRight());

        if (rightRows < BROADCAST_THRESHOLD_ROWS) {
            join.setDistributionType(JoinNode.JoinDistributionType.BROADCAST);
        } else {
            join.setDistributionType(JoinNode.JoinDistributionType.SHUFFLE);
        }
    }
}
