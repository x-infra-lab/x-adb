package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.expr.IsNullExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import io.github.xinfra.lab.adb.fe.planner.AggregateNode;
import io.github.xinfra.lab.adb.fe.planner.FilterNode;
import io.github.xinfra.lab.adb.fe.planner.JoinNode;
import io.github.xinfra.lab.adb.fe.planner.LimitNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ProjectNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;
import io.github.xinfra.lab.adb.fe.planner.SortNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class ColumnPruning implements OptimizerRule {

    @Override
    public PlanNode apply(PlanNode root) {
        Set<String> required = new HashSet<>();
        collectRequired(root, required);
        propagateToScan(root, required);
        return root;
    }

    private void collectRequired(PlanNode node, Set<String> required) {
        if (node instanceof ProjectNode) {
            for (ParsedStatement.SelectItem item : ((ProjectNode) node).getProjections()) {
                if (item.isStar()) {
                    if (node.getChild(0).getOutputSchema() != null) {
                        for (int i = 0; i < node.getChild(0).getOutputSchema().getColumnCount(); i++) {
                            required.add(node.getChild(0).getOutputSchema().getColumn(i).getName().toLowerCase());
                        }
                    }
                } else if (item.getExpr() != null) {
                    collectExprColumns(item.getExpr(), required);
                }
            }
        }

        if (node instanceof AggregateNode) {
            AggregateNode agg = (AggregateNode) node;
            if (agg.getGroupByExprs() != null) {
                for (Expr e : agg.getGroupByExprs()) collectExprColumns(e, required);
            }
            for (ParsedStatement.SelectItem item : agg.getSelectItems()) {
                if (item.getExpr() != null) collectExprColumns(item.getExpr(), required);
            }
        }

        if (node instanceof FilterNode) {
            collectExprColumns(((FilterNode) node).getPredicate(), required);
        }

        if (node instanceof SortNode) {
            for (ParsedStatement.OrderByElement e : ((SortNode) node).getOrderByElements()) {
                collectExprColumns(e.getExpr(), required);
            }
        }

        if (node instanceof JoinNode) {
            JoinNode join = (JoinNode) node;
            if (join.getOnCondition() != null) {
                collectExprColumns(join.getOnCondition(), required);
            }
        }

        if (node instanceof ScanNode) {
            ScanNode scan = (ScanNode) node;
            if (scan.getPredicate() != null) {
                collectExprColumns(scan.getPredicate(), required);
            }
        }

        for (int i = 0; i < node.getChildCount(); i++) {
            collectRequired(node.getChild(i), required);
        }
    }

    private void propagateToScan(PlanNode node, Set<String> required) {
        if (node instanceof ScanNode) {
            ScanNode scan = (ScanNode) node;
            if (required.isEmpty()) return;

            List<String> pruned = new ArrayList<>();
            for (String col : scan.getRequiredColumns()) {
                if (required.contains(col.toLowerCase())) {
                    pruned.add(col);
                }
            }
            if (!pruned.isEmpty()) {
                scan.setRequiredColumns(pruned);
                scan.setOutputSchema(scan.getTableSchema().project(pruned));
            }
        }

        for (int i = 0; i < node.getChildCount(); i++) {
            propagateToScan(node.getChild(i), required);
        }

        if (node instanceof JoinNode) {
            ((JoinNode) node).computeOutputSchema();
        }
    }

    private void collectExprColumns(Expr expr, Set<String> cols) {
        if (expr instanceof ColumnRef) {
            cols.add(((ColumnRef) expr).getColumnName().toLowerCase());
        } else if (expr instanceof BinaryExpr) {
            collectExprColumns(((BinaryExpr) expr).getLeft(), cols);
            collectExprColumns(((BinaryExpr) expr).getRight(), cols);
        } else if (expr instanceof UnaryExpr) {
            collectExprColumns(((UnaryExpr) expr).getOperand(), cols);
        } else if (expr instanceof IsNullExpr) {
            collectExprColumns(((IsNullExpr) expr).getOperand(), cols);
        } else if (expr instanceof FunctionCallExpr) {
            FunctionCallExpr fn = (FunctionCallExpr) expr;
            if (!fn.isStar()) {
                for (Expr arg : fn.getArgs()) collectExprColumns(arg, cols);
            }
        }
    }
}
