package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;

import java.util.ArrayList;
import java.util.List;

public class ScanNode extends PlanNode {

    private final String databaseName;
    private final String tableName;
    private final TableSchema tableSchema;
    private List<String> requiredColumns;
    private Expr predicate;
    private boolean lateMaterialization;
    private List<String> filterColumns;
    private List<String> remainingColumns;

    public ScanNode(String databaseName, String tableName, TableSchema tableSchema) {
        super();
        this.databaseName = databaseName;
        this.tableName = tableName;
        this.tableSchema = tableSchema;
        this.requiredColumns = new ArrayList<>();
        for (int i = 0; i < tableSchema.getColumnCount(); i++) {
            requiredColumns.add(tableSchema.getColumn(i).getName());
        }
        this.outputSchema = tableSchema;
    }

    public String getDatabaseName() { return databaseName; }
    public String getTableName() { return tableName; }
    public TableSchema getTableSchema() { return tableSchema; }
    public List<String> getRequiredColumns() { return requiredColumns; }
    public void setRequiredColumns(List<String> columns) { this.requiredColumns = columns; }
    public Expr getPredicate() { return predicate; }
    public void setPredicate(Expr predicate) { this.predicate = predicate; }
    public boolean isLateMaterialization() { return lateMaterialization; }
    public void setLateMaterialization(boolean lateMaterialization) { this.lateMaterialization = lateMaterialization; }
    public List<String> getFilterColumns() { return filterColumns; }
    public void setFilterColumns(List<String> filterColumns) { this.filterColumns = filterColumns; }
    public List<String> getRemainingColumns() { return remainingColumns; }
    public void setRemainingColumns(List<String> remainingColumns) { this.remainingColumns = remainingColumns; }

    @Override
    public String explain(int indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent(indent)).append("SCAN ").append(databaseName).append(".").append(tableName);
        sb.append(" [cols=").append(requiredColumns).append("]");
        if (predicate != null) sb.append(" [pred=").append(predicate).append("]");
        return sb.toString();
    }
}
