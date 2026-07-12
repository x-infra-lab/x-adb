package io.github.xinfra.lab.adb.fe.planner;

import io.github.xinfra.lab.adb.common.exception.AnalysisException;
import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.expr.IsNullExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;

import java.util.HashSet;
import java.util.Set;

public class Analyzer {

    private final Catalog catalog;

    public Analyzer(Catalog catalog) {
        this.catalog = catalog;
    }

    public void analyzeSelect(String currentDb, ParsedStatement.SelectStatement stmt) throws AnalysisException {
        String dbName = resolveDatabase(stmt.getTableRef().getDatabaseName(), currentDb);
        Table table = resolveTable(dbName, stmt.getTableRef().getTableName());
        TableSchema schema = table.getSchema();

        TableSchema combinedSchema = schema;
        if (stmt.getJoins() != null && !stmt.getJoins().isEmpty()) {
            TableSchema.Builder builder = TableSchema.builder();
            for (int i = 0; i < schema.getColumnCount(); i++) {
                builder.addColumn(schema.getColumn(i));
            }
            for (ParsedStatement.JoinClause join : stmt.getJoins()) {
                String joinDbName = resolveDatabase(join.getTableRef().getDatabaseName(), currentDb);
                Table joinTable = resolveTable(joinDbName, join.getTableRef().getTableName());
                TableSchema joinSchema = joinTable.getSchema();
                for (int i = 0; i < joinSchema.getColumnCount(); i++) {
                    builder.addColumn(joinSchema.getColumn(i));
                }
                validateExpr(join.getOnCondition(), builder.build());
            }
            combinedSchema = builder.build();
        }

        for (ParsedStatement.SelectItem item : stmt.getSelectItems()) {
            if (!item.isStar() && item.getExpr() != null) {
                validateExpr(item.getExpr(), combinedSchema);
            }
        }

        if (stmt.getWhere() != null) {
            validateExpr(stmt.getWhere(), combinedSchema);
        }

        if (stmt.getGroupBy() != null) {
            for (Expr e : stmt.getGroupBy()) {
                validateExpr(e, combinedSchema);
            }
        }

        if (stmt.getOrderBy() != null) {
            for (ParsedStatement.OrderByElement e : stmt.getOrderBy()) {
                validateExpr(e.getExpr(), combinedSchema);
            }
        }
    }

    public void analyzeUpdate(String currentDb, ParsedStatement.UpdateStatement stmt) throws AnalysisException {
        String dbName = resolveDatabase(stmt.getDatabaseName(), currentDb);
        Table table = resolveTable(dbName, stmt.getTableName());
        TableSchema schema = table.getSchema();

        for (ParsedStatement.Assignment assignment : stmt.getAssignments()) {
            if (!schema.hasColumn(assignment.getColumnName())) {
                throw new AnalysisException("Column not found: " + assignment.getColumnName());
            }
            validateExpr(assignment.getValue(), schema);
        }

        if (stmt.getWhere() != null) {
            validateExpr(stmt.getWhere(), schema);
        }
    }

    public void analyzeDelete(String currentDb, ParsedStatement.DeleteStatement stmt) throws AnalysisException {
        String dbName = resolveDatabase(stmt.getDatabaseName(), currentDb);
        resolveTable(dbName, stmt.getTableName());

        if (stmt.getWhere() != null) {
            Table table = resolveTable(dbName, stmt.getTableName());
            validateExpr(stmt.getWhere(), table.getSchema());
        }
    }

    public void analyzeInsert(String currentDb, ParsedStatement.InsertStatement stmt) throws AnalysisException {
        String dbName = resolveDatabase(stmt.getDatabaseName(), currentDb);
        Table table = resolveTable(dbName, stmt.getTableName());
        TableSchema schema = table.getSchema();

        if (stmt.getColumns() != null) {
            for (String col : stmt.getColumns()) {
                if (!schema.hasColumn(col)) {
                    throw new AnalysisException("Column not found: " + col);
                }
            }
        }
    }

    public String resolveDatabase(String explicitDb, String currentDb) throws AnalysisException {
        String dbName = explicitDb != null ? explicitDb : currentDb;
        if (dbName == null) {
            throw new AnalysisException("No database selected");
        }
        return dbName;
    }

    public Table resolveTable(String dbName, String tableName) throws AnalysisException {
        Database db;
        try {
            db = catalog.getDatabase(dbName);
        } catch (Exception e) {
            throw new AnalysisException("Database not found: " + dbName);
        }
        Table table = db.getTable(tableName);
        if (table == null) {
            throw new AnalysisException("Table not found: " + tableName);
        }
        return table;
    }

    private void validateExpr(Expr expr, TableSchema schema) throws AnalysisException {
        if (expr instanceof ColumnRef) {
            String colName = ((ColumnRef) expr).getColumnName();
            if (!schema.hasColumn(colName)) {
                throw new AnalysisException("Column not found: " + colName);
            }
        } else if (expr instanceof BinaryExpr) {
            validateExpr(((BinaryExpr) expr).getLeft(), schema);
            validateExpr(((BinaryExpr) expr).getRight(), schema);
        } else if (expr instanceof UnaryExpr) {
            validateExpr(((UnaryExpr) expr).getOperand(), schema);
        } else if (expr instanceof IsNullExpr) {
            validateExpr(((IsNullExpr) expr).getOperand(), schema);
        } else if (expr instanceof FunctionCallExpr) {
            FunctionCallExpr fn = (FunctionCallExpr) expr;
            validateAggFunction(fn.getFunctionName());
            if (!fn.isStar()) {
                for (Expr arg : fn.getArgs()) {
                    validateExpr(arg, schema);
                }
            }
        }
    }

    private static final Set<String> SUPPORTED_FUNCTIONS = new HashSet<>();
    static {
        SUPPORTED_FUNCTIONS.add("COUNT");
        SUPPORTED_FUNCTIONS.add("SUM");
        SUPPORTED_FUNCTIONS.add("AVG");
        SUPPORTED_FUNCTIONS.add("MIN");
        SUPPORTED_FUNCTIONS.add("MAX");
    }

    private void validateAggFunction(String name) throws AnalysisException {
        if (!SUPPORTED_FUNCTIONS.contains(name.toUpperCase())) {
            throw new AnalysisException("Unknown function: " + name);
        }
    }
}
