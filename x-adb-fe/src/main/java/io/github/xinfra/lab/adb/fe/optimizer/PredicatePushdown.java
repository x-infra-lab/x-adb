package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.expr.IsNullExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.fe.planner.FilterNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ProjectNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;

import java.util.HashSet;
import java.util.Set;

public class PredicatePushdown implements OptimizerRule {

    @Override
    public PlanNode apply(PlanNode root) {
        return pushDown(root);
    }

    private PlanNode pushDown(PlanNode node) {
        for (int i = 0; i < node.getChildCount(); i++) {
            node.setChild(i, pushDown(node.getChild(i)));
        }

        if (!(node instanceof FilterNode)) return node;

        FilterNode filter = (FilterNode) node;
        PlanNode child = filter.getChild(0);

        if (child instanceof FilterNode) {
            FilterNode childFilter = (FilterNode) child;
            Expr merged = new BinaryExpr(BinaryExpr.Op.AND, filter.getPredicate(), childFilter.getPredicate());
            filter.setPredicate(merged);
            filter.setChild(0, childFilter.getChild(0));
            return pushDown(filter);
        }

        if (child instanceof ProjectNode) {
            ProjectNode project = (ProjectNode) child;
            PlanNode grandchild = project.getChild(0);
            Set<String> predicateCols = collectColumns(filter.getPredicate());
            Set<String> inputCols = schemaColumns(grandchild);

            if (inputCols.containsAll(predicateCols)) {
                FilterNode pushed = new FilterNode(grandchild, filter.getPredicate());
                project.setChild(0, pushed);
                return pushDown(project);
            }
        }

        if (child instanceof ScanNode) {
            ScanNode scan = (ScanNode) child;
            if (scan.getPredicate() == null) {
                scan.setPredicate(filter.getPredicate());
            } else {
                scan.setPredicate(new BinaryExpr(BinaryExpr.Op.AND, scan.getPredicate(), filter.getPredicate()));
            }
            return scan;
        }

        return node;
    }

    private Set<String> collectColumns(Expr expr) {
        Set<String> cols = new HashSet<>();
        doCollect(expr, cols);
        return cols;
    }

    private void doCollect(Expr expr, Set<String> cols) {
        if (expr instanceof ColumnRef) {
            cols.add(((ColumnRef) expr).getColumnName().toLowerCase());
        } else if (expr instanceof BinaryExpr) {
            doCollect(((BinaryExpr) expr).getLeft(), cols);
            doCollect(((BinaryExpr) expr).getRight(), cols);
        } else if (expr instanceof UnaryExpr) {
            doCollect(((UnaryExpr) expr).getOperand(), cols);
        } else if (expr instanceof IsNullExpr) {
            doCollect(((IsNullExpr) expr).getOperand(), cols);
        } else if (expr instanceof FunctionCallExpr) {
            for (Expr arg : ((FunctionCallExpr) expr).getArgs()) {
                doCollect(arg, cols);
            }
        }
    }

    private Set<String> schemaColumns(PlanNode node) {
        Set<String> cols = new HashSet<>();
        if (node.getOutputSchema() != null) {
            for (int i = 0; i < node.getOutputSchema().getColumnCount(); i++) {
                cols.add(node.getOutputSchema().getColumn(i).getName().toLowerCase());
            }
        }
        return cols;
    }
}
