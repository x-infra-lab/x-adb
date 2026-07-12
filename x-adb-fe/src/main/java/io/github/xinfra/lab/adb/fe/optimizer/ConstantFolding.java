package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.fe.planner.FilterNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;

public class ConstantFolding implements OptimizerRule {

    @Override
    public PlanNode apply(PlanNode root) {
        return fold(root);
    }

    private PlanNode fold(PlanNode node) {
        for (int i = 0; i < node.getChildCount(); i++) {
            node.setChild(i, fold(node.getChild(i)));
        }

        if (node instanceof FilterNode) {
            FilterNode filter = (FilterNode) node;
            filter.setPredicate(foldExpr(filter.getPredicate()));
        }

        if (node instanceof ScanNode) {
            ScanNode scan = (ScanNode) node;
            if (scan.getPredicate() != null) {
                scan.setPredicate(foldExpr(scan.getPredicate()));
            }
        }

        return node;
    }

    private Expr foldExpr(Expr expr) {
        if (expr instanceof BinaryExpr) {
            BinaryExpr bin = (BinaryExpr) expr;
            Expr left = foldExpr(bin.getLeft());
            Expr right = foldExpr(bin.getRight());

            if (left instanceof LiteralExpr && right instanceof LiteralExpr) {
                LiteralExpr lLit = (LiteralExpr) left;
                LiteralExpr rLit = (LiteralExpr) right;
                if (!lLit.isNull() && !rLit.isNull()) {
                    String result = evaluateConstant(lLit.getValue(), bin.getOp(), rLit.getValue());
                    if (result != null) return new LiteralExpr(result);
                }
            }

            if (left != bin.getLeft() || right != bin.getRight()) {
                return new BinaryExpr(bin.getOp(), left, right);
            }
        }

        if (expr instanceof UnaryExpr) {
            UnaryExpr unary = (UnaryExpr) expr;
            Expr operand = foldExpr(unary.getOperand());
            if (operand instanceof LiteralExpr) {
                LiteralExpr lit = (LiteralExpr) operand;
                if (!lit.isNull() && unary.getOp() == UnaryExpr.Op.MINUS) {
                    try {
                        double val = Double.parseDouble(lit.getValue());
                        return new LiteralExpr(String.valueOf(-val));
                    } catch (NumberFormatException ignored) {
                    }
                }
            }
            if (operand != unary.getOperand()) {
                return new UnaryExpr(unary.getOp(), operand);
            }
        }

        return expr;
    }

    private String evaluateConstant(String leftVal, BinaryExpr.Op op, String rightVal) {
        try {
            double l = Double.parseDouble(leftVal);
            double r = Double.parseDouble(rightVal);
            switch (op) {
                case ADD: return String.valueOf(l + r);
                case SUB: return String.valueOf(l - r);
                case MUL: return String.valueOf(l * r);
                case DIV:
                    if (r == 0) return null;
                    return String.valueOf(l / r);
                default: return null;
            }
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
