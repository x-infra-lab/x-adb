package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.ColumnStatistics;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.TableStatistics;
import io.github.xinfra.lab.adb.fe.planner.AggregateNode;
import io.github.xinfra.lab.adb.fe.planner.FilterNode;
import io.github.xinfra.lab.adb.fe.planner.JoinNode;
import io.github.xinfra.lab.adb.fe.planner.LimitNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ProjectNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;
import io.github.xinfra.lab.adb.fe.planner.SortNode;

public class CostModel {

    private static final long DEFAULT_ROW_COUNT = 1000;
    private static final double COMPARISON_SELECTIVITY = 0.33;
    private static final double EQUALITY_SELECTIVITY = 0.1;
    private static final double RANGE_SELECTIVITY = 0.5;
    private static final double AND_SELECTIVITY_FACTOR = 0.5;
    private static final double OR_SELECTIVITY_FACTOR = 1.5;

    private final Catalog catalog;

    public CostModel(Catalog catalog) {
        this.catalog = catalog;
    }

    public long estimateRowCount(PlanNode node) {
        if (node instanceof ScanNode) {
            return estimateScanRows((ScanNode) node);
        } else if (node instanceof FilterNode) {
            long childRows = estimateRowCount(node.getChild(0));
            double selectivity = estimateSelectivity(((FilterNode) node).getPredicate());
            return Math.max(1, (long) (childRows * selectivity));
        } else if (node instanceof JoinNode) {
            return estimateJoinRows((JoinNode) node);
        } else if (node instanceof AggregateNode) {
            return estimateAggRows((AggregateNode) node);
        } else if (node instanceof LimitNode) {
            long childRows = estimateRowCount(node.getChild(0));
            return Math.min(childRows, ((LimitNode) node).getLimit());
        } else if (node instanceof ProjectNode || node instanceof SortNode) {
            return estimateRowCount(node.getChild(0));
        }
        return DEFAULT_ROW_COUNT;
    }

    public double estimateCost(PlanNode node) {
        long rows = estimateRowCount(node);

        if (node instanceof ScanNode) {
            int cols = ((ScanNode) node).getRequiredColumns().size();
            return rows * Math.max(cols, 1);
        } else if (node instanceof FilterNode) {
            return estimateCost(node.getChild(0)) + rows;
        } else if (node instanceof JoinNode) {
            JoinNode join = (JoinNode) node;
            long leftRows = estimateRowCount(join.getLeft());
            long rightRows = estimateRowCount(join.getRight());
            double childCost = estimateCost(join.getLeft()) + estimateCost(join.getRight());
            return childCost + rightRows + leftRows * 1.1;
        } else if (node instanceof AggregateNode) {
            long inputRows = estimateRowCount(node.getChild(0));
            return estimateCost(node.getChild(0)) + inputRows * 1.5;
        } else if (node instanceof SortNode) {
            long inputRows = estimateRowCount(node.getChild(0));
            double sortCost = inputRows * Math.max(1, Math.log(inputRows) / Math.log(2));
            return estimateCost(node.getChild(0)) + sortCost;
        } else if (node instanceof ProjectNode) {
            return estimateCost(node.getChild(0)) + rows * 0.1;
        } else if (node instanceof LimitNode) {
            return estimateCost(node.getChild(0));
        }
        return rows;
    }

    public double estimateBroadcastJoinCost(JoinNode join, int numInstances) {
        long leftRows = estimateRowCount(join.getLeft());
        long rightRows = estimateRowCount(join.getRight());
        return estimateCost(join.getLeft()) + estimateCost(join.getRight())
                + rightRows * numInstances + leftRows * 1.1;
    }

    public double estimateShuffleJoinCost(JoinNode join) {
        long leftRows = estimateRowCount(join.getLeft());
        long rightRows = estimateRowCount(join.getRight());
        return estimateCost(join.getLeft()) + estimateCost(join.getRight())
                + (leftRows + rightRows) * 2.0 + rightRows + leftRows * 1.1;
    }

    private long estimateScanRows(ScanNode node) {
        try {
            Table table = catalog.getDatabase(node.getDatabaseName())
                    .getTable(node.getTableName());
            if (table != null) {
                TableStatistics stats = table.getStatistics();
                if (stats.hasStats() && stats.getRowCount() > 0) {
                    return stats.getRowCount();
                }
            }
        } catch (Exception ignored) {
        }
        return DEFAULT_ROW_COUNT;
    }

    private long estimateJoinRows(JoinNode node) {
        long leftRows = estimateRowCount(node.getLeft());
        long rightRows = estimateRowCount(node.getRight());

        if (node.getOnCondition() != null) {
            double selectivity = 1.0 / Math.max(leftRows, rightRows);
            selectivity = Math.max(selectivity, 0.001);
            return Math.max(1, (long) (leftRows * rightRows * selectivity));
        }
        return leftRows * rightRows;
    }

    private long estimateAggRows(AggregateNode node) {
        long inputRows = estimateRowCount(node.getChild(0));
        if (node.getGroupByExprs() != null && !node.getGroupByExprs().isEmpty()) {
            return Math.max(1, inputRows / 10);
        }
        return 1;
    }

    private double estimateSelectivity(Expr predicate) {
        if (predicate == null) return 1.0;

        if (predicate instanceof BinaryExpr) {
            BinaryExpr binary = (BinaryExpr) predicate;
            switch (binary.getOp()) {
                case AND: {
                    double leftSel = estimateSelectivity(binary.getLeft());
                    double rightSel = estimateSelectivity(binary.getRight());
                    return leftSel * rightSel;
                }
                case OR: {
                    double leftSel = estimateSelectivity(binary.getLeft());
                    double rightSel = estimateSelectivity(binary.getRight());
                    return Math.min(1.0, leftSel + rightSel - leftSel * rightSel);
                }
                case EQ:
                    return EQUALITY_SELECTIVITY;
                case GT:
                case GE:
                case LT:
                case LE:
                    return COMPARISON_SELECTIVITY;
                case NE:
                    return 1.0 - EQUALITY_SELECTIVITY;
                default:
                    return RANGE_SELECTIVITY;
            }
        }
        return RANGE_SELECTIVITY;
    }
}
