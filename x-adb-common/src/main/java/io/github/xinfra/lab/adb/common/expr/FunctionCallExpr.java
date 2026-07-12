package io.github.xinfra.lab.adb.common.expr;

import java.util.Collections;
import java.util.List;

public class FunctionCallExpr extends Expr {

    private final String functionName;
    private final List<Expr> args;
    private final boolean isStar;

    public FunctionCallExpr(String functionName, List<Expr> args) {
        this.functionName = functionName;
        this.args = args != null ? Collections.unmodifiableList(args) : Collections.emptyList();
        this.isStar = false;
    }

    public FunctionCallExpr(String functionName, boolean isStar) {
        this.functionName = functionName;
        this.args = Collections.emptyList();
        this.isStar = isStar;
    }

    public String getFunctionName() {
        return functionName;
    }

    public List<Expr> getArgs() {
        return args;
    }

    public boolean isStar() {
        return isStar;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder(functionName).append("(");
        if (isStar) {
            sb.append("*");
        } else {
            for (int i = 0; i < args.size(); i++) {
                if (i > 0) sb.append(", ");
                sb.append(args.get(i));
            }
        }
        return sb.append(")").toString();
    }
}
