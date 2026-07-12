package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.planner.JoinNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;

import java.util.List;

public class ColocateJoinRule implements OptimizerRule {

    private final Catalog catalog;

    public ColocateJoinRule(Catalog catalog) {
        this.catalog = catalog;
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
            if (join.getJoinType() == JoinNode.JoinType.INNER) {
                detectColocate(join);
            }
        }
        return node;
    }

    private void detectColocate(JoinNode join) {
        ScanNode leftScan = findScanNode(join.getLeft());
        ScanNode rightScan = findScanNode(join.getRight());
        if (leftScan == null || rightScan == null) return;

        Table leftTable;
        Table rightTable;
        try {
            leftTable = catalog.getDatabase(leftScan.getDatabaseName()).getTable(leftScan.getTableName());
            rightTable = catalog.getDatabase(rightScan.getDatabaseName()).getTable(rightScan.getTableName());
        } catch (Exception e) {
            return;
        }

        if (!catalog.isColocated(leftTable, rightTable)) return;

        List<String> leftDistCols = leftTable.getDistributionInfo().getDistributionColumns();
        List<String> rightDistCols = rightTable.getDistributionInfo().getDistributionColumns();

        if (!joinColumnsMatchDistribution(join.getOnCondition(), leftDistCols, rightDistCols)) return;

        join.setColocateJoin(true);
        join.setDistributionType(JoinNode.JoinDistributionType.COLOCATE);
    }

    private boolean joinColumnsMatchDistribution(Expr condition,
                                                  List<String> leftDistCols,
                                                  List<String> rightDistCols) {
        if (condition == null) return false;
        if (!(condition instanceof BinaryExpr)) return false;

        BinaryExpr binary = (BinaryExpr) condition;

        if (binary.getOp() == BinaryExpr.Op.AND) {
            return joinColumnsMatchDistribution(binary.getLeft(), leftDistCols, rightDistCols)
                    || joinColumnsMatchDistribution(binary.getRight(), leftDistCols, rightDistCols);
        }

        if (binary.getOp() != BinaryExpr.Op.EQ) return false;
        if (!(binary.getLeft() instanceof ColumnRef) || !(binary.getRight() instanceof ColumnRef)) return false;

        String col1 = ((ColumnRef) binary.getLeft()).getColumnName();
        String col2 = ((ColumnRef) binary.getRight()).getColumnName();

        for (int i = 0; i < leftDistCols.size(); i++) {
            String leftDist = leftDistCols.get(i);
            String rightDist = rightDistCols.get(i);
            if ((col1.equalsIgnoreCase(leftDist) && col2.equalsIgnoreCase(rightDist))
                    || (col2.equalsIgnoreCase(leftDist) && col1.equalsIgnoreCase(rightDist))) {
                return true;
            }
        }
        return false;
    }

    private ScanNode findScanNode(PlanNode node) {
        if (node instanceof ScanNode) return (ScanNode) node;
        for (int i = 0; i < node.getChildCount(); i++) {
            ScanNode found = findScanNode(node.getChild(i));
            if (found != null) return found;
        }
        return null;
    }
}
