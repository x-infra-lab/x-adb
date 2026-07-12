package io.github.xinfra.lab.adb.fe.parser;

import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.type.DataType;

import java.util.Collections;
import java.util.List;

public abstract class ParsedStatement {

    public static class CreateDatabase extends ParsedStatement {
        private final String databaseName;
        private final boolean ifNotExists;

        public CreateDatabase(String databaseName, boolean ifNotExists) {
            this.databaseName = databaseName;
            this.ifNotExists = ifNotExists;
        }

        public String getDatabaseName() { return databaseName; }
        public boolean isIfNotExists() { return ifNotExists; }
    }

    public static class DropDatabase extends ParsedStatement {
        private final String databaseName;
        private final boolean ifExists;

        public DropDatabase(String databaseName, boolean ifExists) {
            this.databaseName = databaseName;
            this.ifExists = ifExists;
        }

        public String getDatabaseName() { return databaseName; }
        public boolean isIfExists() { return ifExists; }
    }

    public static class CreateTable extends ParsedStatement {
        private final String databaseName;
        private final String tableName;
        private final boolean ifNotExists;
        private final List<ColumnDef> columns;
        private final KeysType keysType;
        private final List<String> keyColumns;
        private final List<String> distributionColumns;
        private final int buckets;
        private final java.util.Map<String, String> properties;
        private final String partitionColumn;
        private final List<PartitionDef> partitionDefs;

        public CreateTable(String databaseName, String tableName, boolean ifNotExists,
                           List<ColumnDef> columns, KeysType keysType, List<String> keyColumns,
                           List<String> distributionColumns, int buckets) {
            this(databaseName, tableName, ifNotExists, columns, keysType, keyColumns,
                    distributionColumns, buckets, null);
        }

        public CreateTable(String databaseName, String tableName, boolean ifNotExists,
                           List<ColumnDef> columns, KeysType keysType, List<String> keyColumns,
                           List<String> distributionColumns, int buckets,
                           java.util.Map<String, String> properties) {
            this(databaseName, tableName, ifNotExists, columns, keysType, keyColumns,
                    distributionColumns, buckets, properties, null, null);
        }

        public CreateTable(String databaseName, String tableName, boolean ifNotExists,
                           List<ColumnDef> columns, KeysType keysType, List<String> keyColumns,
                           List<String> distributionColumns, int buckets,
                           java.util.Map<String, String> properties,
                           String partitionColumn, List<PartitionDef> partitionDefs) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.ifNotExists = ifNotExists;
            this.columns = Collections.unmodifiableList(columns);
            this.keysType = keysType;
            this.keyColumns = keyColumns != null ? Collections.unmodifiableList(keyColumns) : Collections.emptyList();
            this.distributionColumns = distributionColumns != null ? Collections.unmodifiableList(distributionColumns) : Collections.emptyList();
            this.buckets = buckets;
            this.properties = properties != null ? Collections.unmodifiableMap(properties) : Collections.emptyMap();
            this.partitionColumn = partitionColumn;
            this.partitionDefs = partitionDefs != null ? Collections.unmodifiableList(partitionDefs) : null;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public boolean isIfNotExists() { return ifNotExists; }
        public List<ColumnDef> getColumns() { return columns; }
        public KeysType getKeysType() { return keysType; }
        public List<String> getKeyColumns() { return keyColumns; }
        public List<String> getDistributionColumns() { return distributionColumns; }
        public int getBuckets() { return buckets; }
        public java.util.Map<String, String> getProperties() { return properties; }
        public String getColocateGroup() { return properties.get("colocate_with"); }
        public String getPartitionColumn() { return partitionColumn; }
        public List<PartitionDef> getPartitionDefs() { return partitionDefs; }
    }

    public static class PartitionDef {
        private final String name;
        private final Expr upperBound;

        public PartitionDef(String name, Expr upperBound) {
            this.name = name;
            this.upperBound = upperBound;
        }

        public String getName() { return name; }
        public Expr getUpperBound() { return upperBound; }
        public boolean isMaxValue() { return upperBound == null; }
    }

    public static class ColumnDef {
        private final String name;
        private final DataType dataType;
        private final boolean notNull;
        private final String defaultValue;
        private final int maxLength;

        public ColumnDef(String name, DataType dataType, boolean notNull, String defaultValue, int maxLength) {
            this.name = name;
            this.dataType = dataType;
            this.notNull = notNull;
            this.defaultValue = defaultValue;
            this.maxLength = maxLength;
        }

        public String getName() { return name; }
        public DataType getDataType() { return dataType; }
        public boolean isNotNull() { return notNull; }
        public String getDefaultValue() { return defaultValue; }
        public int getMaxLength() { return maxLength; }
    }

    public static class DropTable extends ParsedStatement {
        private final String databaseName;
        private final String tableName;
        private final boolean ifExists;

        public DropTable(String databaseName, String tableName, boolean ifExists) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.ifExists = ifExists;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public boolean isIfExists() { return ifExists; }
    }

    public static class UseDatabase extends ParsedStatement {
        private final String databaseName;

        public UseDatabase(String databaseName) {
            this.databaseName = databaseName;
        }

        public String getDatabaseName() { return databaseName; }
    }

    public static class ShowDatabases extends ParsedStatement {
    }

    public static class ShowTables extends ParsedStatement {
        private final String databaseName;

        public ShowTables(String databaseName) {
            this.databaseName = databaseName;
        }

        public String getDatabaseName() { return databaseName; }
    }

    public static class InsertStatement extends ParsedStatement {
        private final String databaseName;
        private final String tableName;
        private final List<String> columns;
        private final List<List<Expr>> rows;

        public InsertStatement(String databaseName, String tableName,
                               List<String> columns, List<List<Expr>> rows) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.columns = columns != null ? Collections.unmodifiableList(columns) : null;
            this.rows = Collections.unmodifiableList(rows);
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public List<String> getColumns() { return columns; }
        public List<List<Expr>> getRows() { return rows; }
    }

    public static class SelectStatement extends ParsedStatement {
        private final List<SelectItem> selectItems;
        private final TableRef tableRef;
        private final List<JoinClause> joins;
        private final Expr where;
        private final List<Expr> groupBy;
        private final Expr having;
        private final List<OrderByElement> orderBy;
        private final long limit;
        private final long offset;
        private final boolean distinct;

        public SelectStatement(List<SelectItem> selectItems, TableRef tableRef,
                               List<JoinClause> joins,
                               Expr where, List<Expr> groupBy, Expr having,
                               List<OrderByElement> orderBy, long limit, long offset) {
            this(selectItems, tableRef, joins, where, groupBy, having, orderBy, limit, offset, false);
        }

        public SelectStatement(List<SelectItem> selectItems, TableRef tableRef,
                               List<JoinClause> joins,
                               Expr where, List<Expr> groupBy, Expr having,
                               List<OrderByElement> orderBy, long limit, long offset,
                               boolean distinct) {
            this.selectItems = Collections.unmodifiableList(selectItems);
            this.tableRef = tableRef;
            this.joins = joins != null ? Collections.unmodifiableList(joins) : Collections.emptyList();
            this.where = where;
            this.groupBy = groupBy != null ? Collections.unmodifiableList(groupBy) : null;
            this.having = having;
            this.orderBy = orderBy != null ? Collections.unmodifiableList(orderBy) : null;
            this.limit = limit;
            this.offset = offset;
            this.distinct = distinct;
        }

        public List<SelectItem> getSelectItems() { return selectItems; }
        public TableRef getTableRef() { return tableRef; }
        public List<JoinClause> getJoins() { return joins; }
        public Expr getWhere() { return where; }
        public List<Expr> getGroupBy() { return groupBy; }
        public Expr getHaving() { return having; }
        public List<OrderByElement> getOrderBy() { return orderBy; }
        public long getLimit() { return limit; }
        public long getOffset() { return offset; }
        public boolean isDistinct() { return distinct; }
    }

    public static class JoinClause {
        public enum JoinType { INNER, LEFT, RIGHT }

        private final JoinType joinType;
        private final TableRef tableRef;
        private final Expr onCondition;

        public JoinClause(JoinType joinType, TableRef tableRef, Expr onCondition) {
            this.joinType = joinType;
            this.tableRef = tableRef;
            this.onCondition = onCondition;
        }

        public JoinType getJoinType() { return joinType; }
        public TableRef getTableRef() { return tableRef; }
        public Expr getOnCondition() { return onCondition; }
    }

    public static class UpdateStatement extends ParsedStatement {
        private final String databaseName;
        private final String tableName;
        private final List<Assignment> assignments;
        private final Expr where;

        public UpdateStatement(String databaseName, String tableName,
                               List<Assignment> assignments, Expr where) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.assignments = Collections.unmodifiableList(assignments);
            this.where = where;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public List<Assignment> getAssignments() { return assignments; }
        public Expr getWhere() { return where; }
    }

    public static class Assignment {
        private final String columnName;
        private final Expr value;

        public Assignment(String columnName, Expr value) {
            this.columnName = columnName;
            this.value = value;
        }

        public String getColumnName() { return columnName; }
        public Expr getValue() { return value; }
    }

    public static class DeleteStatement extends ParsedStatement {
        private final String databaseName;
        private final String tableName;
        private final Expr where;

        public DeleteStatement(String databaseName, String tableName, Expr where) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.where = where;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public Expr getWhere() { return where; }
    }

    public static class SelectItem {
        private final Expr expr;
        private final String alias;
        private final boolean isStar;

        public SelectItem(Expr expr, String alias) {
            this.expr = expr;
            this.alias = alias;
            this.isStar = false;
        }

        public SelectItem() {
            this.expr = null;
            this.alias = null;
            this.isStar = true;
        }

        public Expr getExpr() { return expr; }
        public String getAlias() { return alias; }
        public boolean isStar() { return isStar; }
    }

    public static class TableRef {
        private final String databaseName;
        private final String tableName;
        private final String alias;

        public TableRef(String databaseName, String tableName, String alias) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.alias = alias;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public String getAlias() { return alias; }
    }

    public static class AnalyzeTable extends ParsedStatement {
        private final String databaseName;
        private final String tableName;

        public AnalyzeTable(String databaseName, String tableName) {
            this.databaseName = databaseName;
            this.tableName = tableName;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
    }

    public static class ShowProcessList extends ParsedStatement {
    }

    public static class CreateMaterializedView extends ParsedStatement {
        private final String mvName;
        private final SelectStatement selectStatement;

        public CreateMaterializedView(String mvName, SelectStatement selectStatement) {
            this.mvName = mvName;
            this.selectStatement = selectStatement;
        }

        public String getMvName() { return mvName; }
        public SelectStatement getSelectStatement() { return selectStatement; }
    }

    public static class DropMaterializedView extends ParsedStatement {
        private final String mvName;
        private final String databaseName;
        private final String tableName;

        public DropMaterializedView(String mvName, String databaseName, String tableName) {
            this.mvName = mvName;
            this.databaseName = databaseName;
            this.tableName = tableName;
        }

        public String getMvName() { return mvName; }
        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
    }

    public static class LoadDataStatement extends ParsedStatement {
        private final String filePath;
        private final String databaseName;
        private final String tableName;
        private final String columnDelimiter;
        private final String lineDelimiter;
        private final List<String> columns;

        public LoadDataStatement(String filePath, String databaseName, String tableName,
                                  String columnDelimiter, String lineDelimiter, List<String> columns) {
            this.filePath = filePath;
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.columnDelimiter = columnDelimiter != null ? columnDelimiter : "\t";
            this.lineDelimiter = lineDelimiter != null ? lineDelimiter : "\n";
            this.columns = columns;
        }

        public String getFilePath() { return filePath; }
        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public String getColumnDelimiter() { return columnDelimiter; }
        public String getLineDelimiter() { return lineDelimiter; }
        public List<String> getColumns() { return columns; }
    }

    public static class AlterTable extends ParsedStatement {
        public enum AlterType { ADD_COLUMN, DROP_COLUMN }

        private final String databaseName;
        private final String tableName;
        private final AlterType alterType;
        private final ColumnDef newColumn;
        private final String dropColumnName;

        public AlterTable(String databaseName, String tableName,
                          AlterType alterType, ColumnDef newColumn, String dropColumnName) {
            this.databaseName = databaseName;
            this.tableName = tableName;
            this.alterType = alterType;
            this.newColumn = newColumn;
            this.dropColumnName = dropColumnName;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
        public AlterType getAlterType() { return alterType; }
        public ColumnDef getNewColumn() { return newColumn; }
        public String getDropColumnName() { return dropColumnName; }
    }

    public static class UnionStatement extends ParsedStatement {
        private final List<SelectStatement> selects;

        public UnionStatement(List<SelectStatement> selects) {
            this.selects = Collections.unmodifiableList(selects);
        }

        public List<SelectStatement> getSelects() { return selects; }
    }

    public static class OrderByElement {
        private final Expr expr;
        private final boolean ascending;

        public OrderByElement(Expr expr, boolean ascending) {
            this.expr = expr;
            this.ascending = ascending;
        }

        public Expr getExpr() { return expr; }
        public boolean isAscending() { return ascending; }
    }

    public static class ExplainStatement extends ParsedStatement {
        private final ParsedStatement innerStatement;

        public ExplainStatement(ParsedStatement innerStatement) {
            this.innerStatement = innerStatement;
        }

        public ParsedStatement getInnerStatement() { return innerStatement; }
    }

    public static class DescribeTable extends ParsedStatement {
        private final String databaseName;
        private final String tableName;

        public DescribeTable(String databaseName, String tableName) {
            this.databaseName = databaseName;
            this.tableName = tableName;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
    }

    public static class ShowCreateTable extends ParsedStatement {
        private final String databaseName;
        private final String tableName;

        public ShowCreateTable(String databaseName, String tableName) {
            this.databaseName = databaseName;
            this.tableName = tableName;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
    }

    public static class TruncateTable extends ParsedStatement {
        private final String databaseName;
        private final String tableName;

        public TruncateTable(String databaseName, String tableName) {
            this.databaseName = databaseName;
            this.tableName = tableName;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
    }

    public static class ShowBackends extends ParsedStatement {
    }

    public static class ShowTabletStatus extends ParsedStatement {
        private final String databaseName;
        private final String tableName;

        public ShowTabletStatus(String databaseName, String tableName) {
            this.databaseName = databaseName;
            this.tableName = tableName;
        }

        public String getDatabaseName() { return databaseName; }
        public String getTableName() { return tableName; }
    }
}
