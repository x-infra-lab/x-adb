package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.expr.Expr;

import java.util.List;

public class InsertNode extends PlanNode {

    private final String databaseName;
    private final String tableName;
    private final List<String> columns;
    private final List<List<Expr>> rows;

    public InsertNode(String databaseName, String tableName,
                      List<String> columns, List<List<Expr>> rows) {
        super();
        this.databaseName = databaseName;
        this.tableName = tableName;
        this.columns = columns;
        this.rows = rows;
    }

    public String getDatabaseName() { return databaseName; }
    public String getTableName() { return tableName; }
    public List<String> getColumns() { return columns; }
    public List<List<Expr>> getRows() { return rows; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("INSERT INTO ").append(tableName);
        sb.append(" [").append(rows.size()).append(" rows]");
        return sb.toString();
    }
}
