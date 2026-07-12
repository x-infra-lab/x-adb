package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.exception.AnalysisException;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.ArrayList;
import java.util.List;

public class QueryPlanner {

    private final Analyzer analyzer;

    public QueryPlanner(Analyzer analyzer) {
        this.analyzer = analyzer;
    }

    public PlanNode planSelect(String currentDb, ParsedStatement.SelectStatement stmt) throws AnalysisException {
        String dbName = analyzer.resolveDatabase(stmt.getTableRef().getDatabaseName(), currentDb);
        Table table = analyzer.resolveTable(dbName, stmt.getTableRef().getTableName());
        TableSchema tableSchema = table.getSchema();

        PlanNode plan = new ScanNode(dbName, stmt.getTableRef().getTableName(), tableSchema);

        if (stmt.getJoins() != null && !stmt.getJoins().isEmpty()) {
            for (ParsedStatement.JoinClause join : stmt.getJoins()) {
                String joinDbName = analyzer.resolveDatabase(join.getTableRef().getDatabaseName(), currentDb);
                Table joinTable = analyzer.resolveTable(joinDbName, join.getTableRef().getTableName());
                PlanNode rightScan = new ScanNode(joinDbName, join.getTableRef().getTableName(), joinTable.getSchema());
                JoinNode.JoinType joinType = mapJoinType(join.getJoinType());
                JoinNode joinNode = new JoinNode(plan, rightScan, joinType, join.getOnCondition());
                joinNode.computeOutputSchema();
                plan = joinNode;
                tableSchema = joinNode.getOutputSchema();
            }
        }

        if (stmt.getWhere() != null) {
            plan = new FilterNode(plan, stmt.getWhere());
        }

        boolean hasAgg = hasAggregate(stmt.getSelectItems());
        boolean hasGroupBy = stmt.getGroupBy() != null && !stmt.getGroupBy().isEmpty();

        if (hasAgg || hasGroupBy) {
            plan = new AggregateNode(plan, stmt.getGroupBy(), stmt.getSelectItems());
            computeAggregateSchema((AggregateNode) plan, tableSchema);
        }

        if (!hasAgg && !hasGroupBy) {
            plan = new ProjectNode(plan, stmt.getSelectItems());
            computeProjectSchema((ProjectNode) plan, tableSchema);
        }

        if (stmt.isDistinct() && !hasAgg && !hasGroupBy) {
            List<Expr> distinctGroupBy = new ArrayList<>();
            TableSchema projectedSchema = plan.getOutputSchema();
            for (int i = 0; i < projectedSchema.getColumnCount(); i++) {
                distinctGroupBy.add(new ColumnRef(null, projectedSchema.getColumn(i).getName()));
            }
            List<ParsedStatement.SelectItem> distinctItems = new ArrayList<>();
            for (int i = 0; i < projectedSchema.getColumnCount(); i++) {
                distinctItems.add(new ParsedStatement.SelectItem(
                        new ColumnRef(null, projectedSchema.getColumn(i).getName()), null));
            }
            plan = new AggregateNode(plan, distinctGroupBy, distinctItems);
            computeAggregateSchema((AggregateNode) plan, projectedSchema);
        }

        boolean hasOrderBy = stmt.getOrderBy() != null && !stmt.getOrderBy().isEmpty();
        boolean hasLimit = stmt.getLimit() >= 0;

        if (hasOrderBy && hasLimit) {
            plan = new TopNNode(plan, stmt.getOrderBy(), stmt.getLimit(), stmt.getOffset());
        } else if (hasOrderBy) {
            plan = new SortNode(plan, stmt.getOrderBy());
        } else if (hasLimit) {
            plan = new LimitNode(plan, stmt.getLimit(), stmt.getOffset());
        }

        return plan;
    }

    public PlanNode planUnion(String currentDb, ParsedStatement.UnionStatement stmt) throws AnalysisException {
        List<PlanNode> childPlans = new ArrayList<>();
        for (ParsedStatement.SelectStatement select : stmt.getSelects()) {
            childPlans.add(planSelect(currentDb, select));
        }
        return new UnionNode(childPlans);
    }

    public PlanNode planInsert(String currentDb, ParsedStatement.InsertStatement stmt) throws AnalysisException {
        String dbName = analyzer.resolveDatabase(stmt.getDatabaseName(), currentDb);
        return new InsertNode(dbName, stmt.getTableName(), stmt.getColumns(), stmt.getRows());
    }

    private JoinNode.JoinType mapJoinType(ParsedStatement.JoinClause.JoinType type) {
        switch (type) {
            case LEFT: return JoinNode.JoinType.LEFT;
            case RIGHT: return JoinNode.JoinType.RIGHT;
            default: return JoinNode.JoinType.INNER;
        }
    }

    private boolean hasAggregate(List<ParsedStatement.SelectItem> items) {
        for (ParsedStatement.SelectItem item : items) {
            if (item.getExpr() instanceof FunctionCallExpr) return true;
        }
        return false;
    }

    private boolean hasStar(List<ParsedStatement.SelectItem> items) {
        for (ParsedStatement.SelectItem item : items) {
            if (item.isStar()) return true;
        }
        return false;
    }

    private void computeAggregateSchema(AggregateNode node, TableSchema sourceSchema) {
        TableSchema.Builder builder = TableSchema.builder();
        for (ParsedStatement.SelectItem item : node.getSelectItems()) {
            String name = inferColumnName(item);
            DataType type = inferResultType(item, sourceSchema);
            builder.addColumn(name, type);
        }
        node.setOutputSchema(builder.build());
    }

    private void computeProjectSchema(ProjectNode node, TableSchema sourceSchema) {
        TableSchema.Builder builder = TableSchema.builder();
        for (ParsedStatement.SelectItem item : node.getProjections()) {
            if (item.isStar()) {
                for (int i = 0; i < sourceSchema.getColumnCount(); i++) {
                    builder.addColumn(sourceSchema.getColumn(i));
                }
            } else {
                String name = item.getAlias() != null ? item.getAlias() : inferExprName(item.getExpr());
                DataType type = inferExprType(item.getExpr(), sourceSchema);
                builder.addColumn(name, type);
            }
        }
        node.setOutputSchema(builder.build());
    }

    private String inferColumnName(ParsedStatement.SelectItem item) {
        if (item.getAlias() != null) return item.getAlias();
        if (item.getExpr() != null) return item.getExpr().toString();
        return "?";
    }

    private String inferExprName(Expr expr) {
        if (expr instanceof ColumnRef) return ((ColumnRef) expr).getColumnName();
        return expr.toString();
    }

    private DataType inferExprType(Expr expr, TableSchema schema) {
        if (expr instanceof ColumnRef) {
            String col = ((ColumnRef) expr).getColumnName();
            if (schema.hasColumn(col)) return schema.getColumn(col).getDataType();
        }
        if (expr instanceof io.github.xinfra.lab.adb.common.expr.BinaryExpr) {
            return DataType.DOUBLE;
        }
        return DataType.VARCHAR;
    }

    private DataType inferResultType(ParsedStatement.SelectItem item, TableSchema schema) {
        if (item.getExpr() instanceof FunctionCallExpr) {
            FunctionCallExpr fn = (FunctionCallExpr) item.getExpr();
            String funcName = fn.getFunctionName().toUpperCase();
            if ("COUNT".equals(funcName)) return DataType.BIGINT;
            if ("AVG".equals(funcName)) return DataType.DOUBLE;
            if (!fn.getArgs().isEmpty() && fn.getArgs().get(0) instanceof ColumnRef) {
                String col = ((ColumnRef) fn.getArgs().get(0)).getColumnName();
                if (schema.hasColumn(col)) {
                    DataType dt = schema.getColumn(col).getDataType();
                    if ("SUM".equals(funcName) && dt == DataType.INT) return DataType.BIGINT;
                    return dt;
                }
            }
        }
        if (item.getExpr() instanceof ColumnRef) {
            String col = ((ColumnRef) item.getExpr()).getColumnName();
            if (schema.hasColumn(col)) return schema.getColumn(col).getDataType();
        }
        return DataType.VARCHAR;
    }
}
