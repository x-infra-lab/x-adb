package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.fe.planner.JoinNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JoinReorderRule implements OptimizerRule {

    private static final Logger LOG = LoggerFactory.getLogger(JoinReorderRule.class);

    private final CostModel costModel;

    public JoinReorderRule(CostModel costModel) {
        this.costModel = costModel;
    }

    @Override
    public PlanNode apply(PlanNode root) {
        return reorderRecursive(root);
    }

    private PlanNode reorderRecursive(PlanNode node) {
        for (int i = 0; i < node.getChildCount(); i++) {
            node.setChild(i, reorderRecursive(node.getChild(i)));
        }

        if (node instanceof JoinNode) {
            JoinNode join = (JoinNode) node;
            return optimizeJoinOrder(join);
        }
        return node;
    }

    private PlanNode optimizeJoinOrder(JoinNode join) {
        long leftRows = costModel.estimateRowCount(join.getLeft());
        long rightRows = costModel.estimateRowCount(join.getRight());

        if (join.getJoinType() == JoinNode.JoinType.INNER && rightRows > leftRows) {
            LOG.debug("Swapping join sides: left={} rows, right={} rows", leftRows, rightRows);
            JoinNode swapped = new JoinNode(
                    join.getRight(), join.getLeft(),
                    join.getJoinType(), join.getOnCondition());
            swapped.computeOutputSchema();
            swapped.setDistributionType(join.getDistributionType());
            swapped.setColocateJoin(join.isColocateJoin());
            return swapped;
        }

        return join;
    }
}
