package io.github.xinfra.lab.adb.common.expr;

public class BinaryExpr extends Expr {

    public enum Op {
        ADD("+"), SUB("-"), MUL("*"), DIV("/"),
        EQ("="), NE("!="), LT("<"), LE("<="), GT(">"), GE(">="),
        AND("AND"), OR("OR");

        private final String symbol;

        Op(String symbol) {
            this.symbol = symbol;
        }

        public String getSymbol() {
            return symbol;
        }
    }

    private final Op op;
    private final Expr left;
    private final Expr right;

    public BinaryExpr(Op op, Expr left, Expr right) {
        this.op = op;
        this.left = left;
        this.right = right;
    }

    public Op getOp() {
        return op;
    }

    public Expr getLeft() {
        return left;
    }

    public Expr getRight() {
        return right;
    }

    @Override
    public String toString() {
        return "(" + left + " " + op.getSymbol() + " " + right + ")";
    }
}
