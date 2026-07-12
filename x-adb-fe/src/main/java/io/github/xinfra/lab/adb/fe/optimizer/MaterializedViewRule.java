package io.github.xinfra.lab.adb.fe.optimizer;

import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.MaterializedView;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import io.github.xinfra.lab.adb.fe.planner.AggregateNode;
import io.github.xinfra.lab.adb.fe.planner.PlanNode;
import io.github.xinfra.lab.adb.fe.planner.ScanNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class MaterializedViewRule implements OptimizerRule {

    private static final Logger LOG = LoggerFactory.getLogger(MaterializedViewRule.class);

    private final Catalog catalog;

    public MaterializedViewRule(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public PlanNode apply(PlanNode root) {
        return rewrite(root);
    }

    private PlanNode rewrite(PlanNode node) {
        for (int i = 0; i < node.getChildCount(); i++) {
            node.setChild(i, rewrite(node.getChild(i)));
        }

        if (!(node instanceof AggregateNode)) {
            return node;
        }

        AggregateNode aggNode = (AggregateNode) node;
        if (aggNode.getChildCount() != 1 || !(aggNode.getChild(0) instanceof ScanNode)) {
            return node;
        }

        ScanNode scanNode = (ScanNode) aggNode.getChild(0);

        Table baseTable;
        try {
            Database db = catalog.getDatabase(scanNode.getDatabaseName());
            baseTable = db.getTable(scanNode.getTableName());
        } catch (Exception e) {
            return node;
        }

        if (baseTable == null || baseTable.getMaterializedViews().isEmpty()) {
            return node;
        }

        List<String> queryGroupBy = extractGroupByColumns(aggNode.getGroupByExprs());
        List<String> queryAggFunctions = extractAggFunctions(aggNode.getSelectItems());

        if (queryGroupBy.isEmpty() && queryAggFunctions.isEmpty()) {
            return node;
        }

        for (MaterializedView mv : baseTable.getMaterializedViews()) {
            if (mv.canAnswer(queryGroupBy, queryAggFunctions) && mv.getMvTable() != null) {
                try {
                    Database mvDb = catalog.getDatabase(scanNode.getDatabaseName());
                    if (mvDb.getTable(mv.getMvTable().getName()) == null) {
                        continue;
                    }
                } catch (Exception e) {
                    continue;
                }

                LOG.info("Rewriting query to use MV '{}' on table '{}'",
                        mv.getMvName(), scanNode.getTableName());

                ScanNode mvScan = new ScanNode(scanNode.getDatabaseName(),
                        mv.getMvTable().getName(), mv.getMvSchema());

                List<String> mvCols = new ArrayList<>();
                for (int i = 0; i < mv.getMvSchema().getColumnCount(); i++) {
                    mvCols.add(mv.getMvSchema().getColumn(i).getName());
                }
                mvScan.setRequiredColumns(mvCols);
                mvScan.setOutputSchema(mv.getMvSchema());

                if (queryGroupBy.size() == mv.getGroupByColumns().size()) {
                    mvScan.setOutputSchema(mv.getMvSchema());
                    return mvScan;
                }

                aggNode.setChild(0, mvScan);
                return aggNode;
            }
        }

        return node;
    }

    private List<String> extractGroupByColumns(List<Expr> groupByExprs) {
        List<String> columns = new ArrayList<>();
        if (groupByExprs == null) return columns;
        for (Expr expr : groupByExprs) {
            if (expr instanceof ColumnRef) {
                columns.add(((ColumnRef) expr).getColumnName());
            }
        }
        return columns;
    }

    private List<String> extractAggFunctions(List<ParsedStatement.SelectItem> selectItems) {
        List<String> funcs = new ArrayList<>();
        if (selectItems == null) return funcs;
        for (ParsedStatement.SelectItem item : selectItems) {
            if (item.isStar()) continue;
            Expr expr = item.getExpr();
            if (expr instanceof FunctionCallExpr) {
                FunctionCallExpr func = (FunctionCallExpr) expr;
                String sourceCol = null;
                if (!func.isStar() && func.getArgs() != null && !func.getArgs().isEmpty()) {
                    Expr arg = func.getArgs().get(0);
                    if (arg instanceof ColumnRef) {
                        sourceCol = ((ColumnRef) arg).getColumnName();
                    }
                }
                String desc = func.getFunctionName() + "(" +
                        (sourceCol != null ? sourceCol : "*") + ")";
                funcs.add(desc);
            }
        }
        return funcs;
    }
}
