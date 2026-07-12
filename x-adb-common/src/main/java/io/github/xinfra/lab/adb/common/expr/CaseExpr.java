package io.github.xinfra.lab.adb.common.expr;

import java.util.Collections;
import java.util.List;

public class CaseExpr extends Expr {

    public static class WhenClause {
        private final Expr condition;
        private final Expr result;

        public WhenClause(Expr condition, Expr result) {
            this.condition = condition;
            this.result = result;
        }

        public Expr getCondition() { return condition; }
        public Expr getResult() { return result; }
    }

    private final List<WhenClause> whenClauses;
    private final Expr elseResult;

    public CaseExpr(List<WhenClause> whenClauses, Expr elseResult) {
        this.whenClauses = Collections.unmodifiableList(whenClauses);
        this.elseResult = elseResult;
    }

    public List<WhenClause> getWhenClauses() { return whenClauses; }
    public Expr getElseResult() { return elseResult; }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("CASE");
        for (WhenClause wc : whenClauses) {
            sb.append(" WHEN ").append(wc.condition).append(" THEN ").append(wc.result);
        }
        if (elseResult != null) {
            sb.append(" ELSE ").append(elseResult);
        }
        sb.append(" END");
        return sb.toString();
    }
}
