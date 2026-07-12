package io.github.xinfra.lab.adb.common.expr;

public class UnaryExpr extends Expr {

    public enum Op {
        NOT("NOT"), MINUS("-");

        private final String symbol;

        Op(String symbol) {
            this.symbol = symbol;
        }

        public String getSymbol() {
            return symbol;
        }
    }

    private final Op op;
    private final Expr operand;

    public UnaryExpr(Op op, Expr operand) {
        this.op = op;
        this.operand = operand;
    }

    public Op getOp() {
        return op;
    }

    public Expr getOperand() {
        return operand;
    }

    @Override
    public String toString() {
        return op.getSymbol() + " " + operand;
    }
}
