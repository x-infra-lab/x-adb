package io.github.xinfra.lab.adb.common.expr;

public class ColumnRef extends Expr {

    private final String tableName;
    private final String columnName;

    public ColumnRef(String columnName) {
        this(null, columnName);
    }

    public ColumnRef(String tableName, String columnName) {
        this.tableName = tableName;
        this.columnName = columnName;
    }

    public String getTableName() {
        return tableName;
    }

    public String getColumnName() {
        return columnName;
    }

    @Override
    public String toString() {
        return tableName != null ? tableName + "." + columnName : columnName;
    }
}
