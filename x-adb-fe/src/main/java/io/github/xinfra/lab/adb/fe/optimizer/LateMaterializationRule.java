package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.expr.IsNullExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.fe.planner.FilterNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class LateMaterializationRule implements OptimizerRule {

    @Override
    public PlanNode apply(PlanNode root) {
        return transform(root);
    }

    private PlanNode transform(PlanNode node) {
        for (int i = 0; i < node.getChildCount(); i++) {
            PlanNode transformed = transform(node.getChild(i));
            node.setChild(i, transformed);
        }

        if (node instanceof ScanNode) {
            ScanNode scan = (ScanNode) node;
            if (scan.getPredicate() != null) {
                tryApplyLateMaterialization(scan);
            }
        }

        return node;
    }

    private void tryApplyLateMaterialization(ScanNode scan) {
        Set<String> filterColumnSet = new HashSet<>();
        collectExprColumns(scan.getPredicate(), filterColumnSet);

        List<String> required = scan.getRequiredColumns();
        if (filterColumnSet.size() >= required.size()) return;
        if (required.size() < 3) return;

        double ratio = (double) filterColumnSet.size() / required.size();
        if (ratio >= 0.5) return;

        List<String> filterColumns = new ArrayList<>();
        List<String> remainingColumns = new ArrayList<>();
        for (String col : required) {
            if (filterColumnSet.contains(col.toLowerCase())) {
                filterColumns.add(col);
            } else {
                remainingColumns.add(col);
            }
        }

        if (filterColumns.isEmpty() || remainingColumns.isEmpty()) return;

        scan.setLateMaterialization(true);
        scan.setFilterColumns(filterColumns);
        scan.setRemainingColumns(remainingColumns);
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
