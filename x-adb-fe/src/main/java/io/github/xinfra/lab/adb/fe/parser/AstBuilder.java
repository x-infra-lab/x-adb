package io.github.xinfra.lab.adb.fe.parser;

import io.github.xinfra.lab.adb.common.expr.BinaryExpr;
import io.github.xinfra.lab.adb.common.expr.CaseExpr;
import io.github.xinfra.lab.adb.common.expr.CastExpr;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.FunctionCallExpr;
import io.github.xinfra.lab.adb.common.expr.InListExpr;
import io.github.xinfra.lab.adb.common.expr.IsNullExpr;
import io.github.xinfra.lab.adb.common.expr.LikeExpr;
import io.github.xinfra.lab.adb.common.expr.LiteralExpr;
import io.github.xinfra.lab.adb.common.expr.StarExpr;
import io.github.xinfra.lab.adb.common.expr.UnaryExpr;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.type.DataType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class AstBuilder extends MySQLBaseVisitor<Object> {

    @Override
    public ParsedStatement visitSqlStatement(MySQLParser.SqlStatementContext ctx) {
        if (ctx.ddlStatement() != null) return (ParsedStatement) visit(ctx.ddlStatement());
        if (ctx.dmlStatement() != null) return (ParsedStatement) visit(ctx.dmlStatement());
        if (ctx.dqlStatement() != null) return (ParsedStatement) visit(ctx.dqlStatement());
        if (ctx.useStatement() != null) return (ParsedStatement) visit(ctx.useStatement());
        if (ctx.showStatement() != null) return (ParsedStatement) visit(ctx.showStatement());
        if (ctx.analyzeStatement() != null) return (ParsedStatement) visit(ctx.analyzeStatement());
        if (ctx.explainStatement() != null) return (ParsedStatement) visit(ctx.explainStatement());
        throw new UnsupportedOperationException("Unknown statement type");
    }

    // ---------- EXPLAIN ----------
    @Override
    public ParsedStatement visitExplainStmt(MySQLParser.ExplainStmtContext ctx) {
        ParsedStatement inner = (ParsedStatement) visit(ctx.dqlStatement());
        return new ParsedStatement.ExplainStatement(inner);
    }

    // ---------- ANALYZE ----------
    @Override
    public ParsedStatement visitAnalyzeTable(MySQLParser.AnalyzeTableContext ctx) {
        String tableName;
        String dbName = null;
        MySQLParser.TableNameContext tCtx = ctx.tableName();
        if (tCtx.databaseName() != null) {
            dbName = tCtx.databaseName().getText();
        }
        tableName = tCtx.identifier().getText();
        return new ParsedStatement.AnalyzeTable(dbName, tableName);
    }

    // ---------- USE ----------
    @Override
    public ParsedStatement visitUseStatement(MySQLParser.UseStatementContext ctx) {
        return new ParsedStatement.UseDatabase(ctx.databaseName().getText());
    }

    // ---------- SHOW ----------
    @Override
    public ParsedStatement visitShowDatabases(MySQLParser.ShowDatabasesContext ctx) {
        return new ParsedStatement.ShowDatabases();
    }

    @Override
    public ParsedStatement visitShowTables(MySQLParser.ShowTablesContext ctx) {
        String db = ctx.databaseName() != null ? ctx.databaseName().getText() : null;
        return new ParsedStatement.ShowTables(db);
    }

    @Override
    public ParsedStatement visitShowProcessList(MySQLParser.ShowProcessListContext ctx) {
        return new ParsedStatement.ShowProcessList();
    }

    @Override
    public ParsedStatement visitDescTable(MySQLParser.DescTableContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        return new ParsedStatement.DescribeTable(dbName, tblName);
    }

    @Override
    public ParsedStatement visitShowBackends(MySQLParser.ShowBackendsContext ctx) {
        return new ParsedStatement.ShowBackends();
    }

    @Override
    public ParsedStatement visitShowTabletStatus(MySQLParser.ShowTabletStatusContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        return new ParsedStatement.ShowTabletStatus(dbName, tblName);
    }

    @Override
    public ParsedStatement visitShowCreateTable(MySQLParser.ShowCreateTableContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        return new ParsedStatement.ShowCreateTable(dbName, tblName);
    }

    // ---------- DDL ----------
    @Override
    public ParsedStatement visitCreateDatabase(MySQLParser.CreateDatabaseContext ctx) {
        String name = ctx.databaseName().getText();
        boolean ifNotExists = ctx.IF() != null;
        return new ParsedStatement.CreateDatabase(name, ifNotExists);
    }

    @Override
    public ParsedStatement visitDropDatabase(MySQLParser.DropDatabaseContext ctx) {
        String name = ctx.databaseName().getText();
        boolean ifExists = ctx.IF() != null;
        return new ParsedStatement.DropDatabase(name, ifExists);
    }

    @Override
    public ParsedStatement visitCreateTable(MySQLParser.CreateTableContext ctx) {
        boolean ifNotExists = ctx.IF() != null;

        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }

        List<ParsedStatement.ColumnDef> columns = new ArrayList<>();
        for (MySQLParser.ColumnDefinitionContext colCtx : ctx.columnDefinitionList().columnDefinition()) {
            columns.add(buildColumnDef(colCtx));
        }

        KeysType keysType = KeysType.DUPLICATE_KEYS;
        List<String> keyColumns = null;
        if (ctx.keysTypeClause() != null) {
            MySQLParser.KeysTypeClauseContext kc = ctx.keysTypeClause();
            if (kc.UNIQUE() != null) keysType = KeysType.UNIQUE_KEYS;
            else if (kc.AGGREGATE() != null) keysType = KeysType.AGGREGATE_KEYS;
            keyColumns = kc.columnNameList().columnName().stream()
                    .map(c -> c.getText()).collect(Collectors.toList());
        }

        List<String> distColumns = null;
        int buckets = 1;
        if (ctx.distributionClause() != null) {
            MySQLParser.DistributionClauseContext dc = ctx.distributionClause();
            distColumns = dc.columnNameList().columnName().stream()
                    .map(c -> c.getText()).collect(Collectors.toList());
            buckets = Integer.parseInt(dc.INTEGER_LITERAL().getText());
        }

        String partitionColumn = null;
        List<ParsedStatement.PartitionDef> partitionDefs = null;
        if (ctx.partitionClause() != null) {
            MySQLParser.PartitionClauseContext pc = ctx.partitionClause();
            partitionColumn = pc.columnName().getText();
            partitionDefs = new ArrayList<>();
            for (MySQLParser.PartitionDefinitionContext pd : pc.partitionDefinition()) {
                if (pd instanceof MySQLParser.BoundedPartitionContext) {
                    MySQLParser.BoundedPartitionContext bp = (MySQLParser.BoundedPartitionContext) pd;
                    String pName = bp.identifier().getText();
                    Expr upperBound = (Expr) visit(bp.expression());
                    partitionDefs.add(new ParsedStatement.PartitionDef(pName, upperBound));
                } else if (pd instanceof MySQLParser.MaxvaluePartitionContext) {
                    MySQLParser.MaxvaluePartitionContext mp = (MySQLParser.MaxvaluePartitionContext) pd;
                    String pName = mp.identifier().getText();
                    partitionDefs.add(new ParsedStatement.PartitionDef(pName, null));
                }
            }
        }

        Map<String, String> properties = null;
        if (ctx.propertiesClause() != null) {
            properties = new HashMap<>();
            for (MySQLParser.PropertyItemContext pi : ctx.propertiesClause().propertyItem()) {
                String key = stripQuotes(pi.STRING_LITERAL(0).getText());
                String value = stripQuotes(pi.STRING_LITERAL(1).getText());
                properties.put(key, value);
            }
        }

        return new ParsedStatement.CreateTable(dbName, tblName, ifNotExists,
                columns, keysType, keyColumns, distColumns, buckets, properties,
                partitionColumn, partitionDefs);
    }

    private String stripQuotes(String s) {
        if (s != null && s.length() >= 2 && s.startsWith("'") && s.endsWith("'")) {
            return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private ParsedStatement.ColumnDef buildColumnDef(MySQLParser.ColumnDefinitionContext ctx) {
        String name = ctx.columnName().getText();
        DataType type = resolveDataType(ctx.dataType());
        boolean notNull = ctx.NOT() != null;
        String defaultVal = null;
        int maxLength = 0;

        if (ctx.defaultValue() != null) {
            defaultVal = ctx.defaultValue().getText();
        }
        if (ctx.dataType().VARCHAR_TYPE() != null && ctx.dataType().INTEGER_LITERAL() != null) {
            maxLength = Integer.parseInt(ctx.dataType().INTEGER_LITERAL().getText());
        }

        return new ParsedStatement.ColumnDef(name, type, notNull, defaultVal, maxLength);
    }

    private DataType resolveDataType(MySQLParser.DataTypeContext ctx) {
        if (ctx.BOOLEAN_TYPE() != null) return DataType.BOOLEAN;
        if (ctx.INT_TYPE() != null) return DataType.INT;
        if (ctx.BIGINT_TYPE() != null) return DataType.BIGINT;
        if (ctx.FLOAT_TYPE() != null) return DataType.FLOAT;
        if (ctx.DOUBLE_TYPE() != null) return DataType.DOUBLE;
        if (ctx.VARCHAR_TYPE() != null) return DataType.VARCHAR;
        if (ctx.DATE_TYPE() != null) return DataType.DATE;
        if (ctx.TIMESTAMP_TYPE() != null) return DataType.TIMESTAMP;
        if (ctx.DECIMAL_TYPE() != null) return DataType.DECIMAL;
        throw new UnsupportedOperationException("Unknown data type: " + ctx.getText());
    }

    @Override
    public ParsedStatement visitCreateMaterializedView(MySQLParser.CreateMaterializedViewContext ctx) {
        String mvName = ctx.identifier().getText();
        ParsedStatement.SelectStatement selectStmt = (ParsedStatement.SelectStatement) visit(ctx.dqlStatement());
        return new ParsedStatement.CreateMaterializedView(mvName, selectStmt);
    }

    @Override
    public ParsedStatement visitDropMaterializedView(MySQLParser.DropMaterializedViewContext ctx) {
        String mvName = ctx.identifier().getText();
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        return new ParsedStatement.DropMaterializedView(mvName, dbName, tblName);
    }

    @Override
    public ParsedStatement visitTruncateTable(MySQLParser.TruncateTableContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        return new ParsedStatement.TruncateTable(dbName, tblName);
    }

    @Override
    public ParsedStatement visitAlterTable(MySQLParser.AlterTableContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }

        MySQLParser.AlterClauseContext alterCtx = ctx.alterClause();
        if (alterCtx instanceof MySQLParser.AddColumnContext) {
            MySQLParser.AddColumnContext addCtx = (MySQLParser.AddColumnContext) alterCtx;
            ParsedStatement.ColumnDef colDef = buildColumnDef(addCtx.columnDefinition());
            return new ParsedStatement.AlterTable(dbName, tblName,
                    ParsedStatement.AlterTable.AlterType.ADD_COLUMN, colDef, null);
        } else if (alterCtx instanceof MySQLParser.DropColumnContext) {
            MySQLParser.DropColumnContext dropCtx = (MySQLParser.DropColumnContext) alterCtx;
            String colName = dropCtx.columnName().getText();
            return new ParsedStatement.AlterTable(dbName, tblName,
                    ParsedStatement.AlterTable.AlterType.DROP_COLUMN, null, colName);
        }
        throw new UnsupportedOperationException("Unknown ALTER clause");
    }

    @Override
    public ParsedStatement visitDropTable(MySQLParser.DropTableContext ctx) {
        boolean ifExists = ctx.IF() != null;
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        return new ParsedStatement.DropTable(dbName, tblName, ifExists);
    }

    // ---------- DML ----------
    @Override
    public ParsedStatement visitUpdateStatement(MySQLParser.UpdateStatementContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }

        List<ParsedStatement.Assignment> assignments = new ArrayList<>();
        for (MySQLParser.AssignmentContext assignCtx : ctx.assignmentList().assignment()) {
            String colName = assignCtx.columnName().getText();
            Expr value = (Expr) visit(assignCtx.expression());
            assignments.add(new ParsedStatement.Assignment(colName, value));
        }

        Expr where = ctx.whereClause() != null ? (Expr) visit(ctx.whereClause().expression()) : null;
        return new ParsedStatement.UpdateStatement(dbName, tblName, assignments, where);
    }

    @Override
    public ParsedStatement visitDeleteStatement(MySQLParser.DeleteStatementContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }

        Expr where = ctx.whereClause() != null ? (Expr) visit(ctx.whereClause().expression()) : null;
        return new ParsedStatement.DeleteStatement(dbName, tblName, where);
    }

    @Override
    public ParsedStatement visitInsertStatement(MySQLParser.InsertStatementContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }

        List<String> columns = null;
        if (ctx.columnNameList() != null) {
            columns = ctx.columnNameList().columnName().stream()
                    .map(c -> c.getText()).collect(Collectors.toList());
        }

        List<List<Expr>> rows = new ArrayList<>();
        for (MySQLParser.ValueRowContext rowCtx : ctx.valueRowList().valueRow()) {
            List<Expr> row = new ArrayList<>();
            for (MySQLParser.ExpressionContext exprCtx : rowCtx.expression()) {
                row.add((Expr) visit(exprCtx));
            }
            rows.add(row);
        }

        return new ParsedStatement.InsertStatement(dbName, tblName, columns, rows);
    }

    @Override
    public ParsedStatement visitLoadDataStatement(MySQLParser.LoadDataStatementContext ctx) {
        String filePath = stripQuotes(ctx.STRING_LITERAL(0).getText());

        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }

        String columnDelimiter = null;
        if (ctx.COLUMNS() != null && ctx.STRING_LITERAL().size() > 1) {
            columnDelimiter = stripQuotes(ctx.STRING_LITERAL(1).getText());
        }

        String lineDelimiter = null;
        int lineDelimIdx = ctx.COLUMNS() != null ? 2 : 1;
        if (ctx.LINES() != null && ctx.STRING_LITERAL().size() > lineDelimIdx) {
            lineDelimiter = stripQuotes(ctx.STRING_LITERAL(lineDelimIdx).getText());
        }

        List<String> columns = null;
        if (ctx.columnNameList() != null) {
            columns = ctx.columnNameList().columnName().stream()
                    .map(c -> c.getText()).collect(Collectors.toList());
        }

        return new ParsedStatement.LoadDataStatement(filePath, dbName, tblName,
                columnDelimiter, lineDelimiter, columns);
    }

    // ---------- DQL ----------
    @Override
    public ParsedStatement visitSingleSelect(MySQLParser.SingleSelectContext ctx) {
        return buildSelectStatement(ctx.selectClause());
    }

    @Override
    public ParsedStatement visitUnionStatement(MySQLParser.UnionStatementContext ctx) {
        List<ParsedStatement.SelectStatement> selects = new ArrayList<>();
        for (MySQLParser.SelectClauseContext sc : ctx.selectClause()) {
            selects.add(buildSelectStatement(sc));
        }
        return new ParsedStatement.UnionStatement(selects);
    }

    private ParsedStatement.SelectStatement buildSelectStatement(MySQLParser.SelectClauseContext ctx) {
        List<ParsedStatement.SelectItem> selectItems = new ArrayList<>();
        for (MySQLParser.SelectItemContext itemCtx : ctx.selectItemList().selectItem()) {
            selectItems.add((ParsedStatement.SelectItem) visit(itemCtx));
        }

        MySQLParser.TableRefListContext refListCtx = ctx.tableRefList();
        ParsedStatement.TableRef tableRef = buildTableRef(refListCtx.tableRef());

        List<ParsedStatement.JoinClause> joins = null;
        if (refListCtx.joinClause() != null && !refListCtx.joinClause().isEmpty()) {
            joins = new ArrayList<>();
            for (MySQLParser.JoinClauseContext joinCtx : refListCtx.joinClause()) {
                ParsedStatement.JoinClause.JoinType joinType = ParsedStatement.JoinClause.JoinType.INNER;
                if (joinCtx.joinType() != null) {
                    if (joinCtx.joinType().LEFT() != null) {
                        joinType = ParsedStatement.JoinClause.JoinType.LEFT;
                    } else if (joinCtx.joinType().RIGHT() != null) {
                        joinType = ParsedStatement.JoinClause.JoinType.RIGHT;
                    }
                }
                ParsedStatement.TableRef rightTable = buildTableRef(joinCtx.tableRef());
                Expr onCondition = (Expr) visit(joinCtx.expression());
                joins.add(new ParsedStatement.JoinClause(joinType, rightTable, onCondition));
            }
        }

        Expr where = ctx.whereClause() != null ? (Expr) visit(ctx.whereClause().expression()) : null;

        List<Expr> groupBy = null;
        if (ctx.groupByClause() != null) {
            groupBy = new ArrayList<>();
            for (MySQLParser.ExpressionContext exprCtx : ctx.groupByClause().expressionList().expression()) {
                groupBy.add((Expr) visit(exprCtx));
            }
        }

        Expr having = ctx.havingClause() != null ? (Expr) visit(ctx.havingClause().expression()) : null;

        List<ParsedStatement.OrderByElement> orderBy = null;
        if (ctx.orderByClause() != null) {
            orderBy = new ArrayList<>();
            for (MySQLParser.OrderByElementContext obCtx : ctx.orderByClause().orderByElement()) {
                Expr expr = (Expr) visit(obCtx.expression());
                boolean asc = obCtx.DESC() == null;
                orderBy.add(new ParsedStatement.OrderByElement(expr, asc));
            }
        }

        long limit = -1;
        long offset = 0;
        if (ctx.limitClause() != null) {
            limit = Long.parseLong(ctx.limitClause().INTEGER_LITERAL(0).getText());
            if (ctx.limitClause().INTEGER_LITERAL().size() > 1) {
                offset = Long.parseLong(ctx.limitClause().INTEGER_LITERAL(1).getText());
            }
        }

        boolean distinct = ctx.DISTINCT() != null;

        return new ParsedStatement.SelectStatement(selectItems, tableRef, joins,
                where, groupBy, having, orderBy, limit, offset, distinct);
    }

    @Override
    public ParsedStatement.SelectItem visitSelectStar(MySQLParser.SelectStarContext ctx) {
        return new ParsedStatement.SelectItem();
    }

    @Override
    public ParsedStatement.SelectItem visitSelectExpr(MySQLParser.SelectExprContext ctx) {
        Expr expr = (Expr) visit(ctx.expression());
        String alias = ctx.alias() != null ? ctx.alias().getText() : null;
        return new ParsedStatement.SelectItem(expr, alias);
    }

    private ParsedStatement.TableRef buildTableRef(MySQLParser.TableRefContext ctx) {
        String dbName = null;
        String tblName;
        MySQLParser.TableNameContext tnCtx = ctx.tableName();
        if (tnCtx.identifier() != null) {
            tblName = tnCtx.identifier().getText();
            if (tnCtx.databaseName() != null) {
                dbName = tnCtx.databaseName().getText();
            }
        } else {
            tblName = tnCtx.getText();
        }
        String alias = ctx.alias() != null ? ctx.alias().getText() : null;
        return new ParsedStatement.TableRef(dbName, tblName, alias);
    }

    // ---------- Expressions ----------
    @Override
    public Expr visitAndExpr(MySQLParser.AndExprContext ctx) {
        Expr left = (Expr) visit(ctx.expression(0));
        Expr right = (Expr) visit(ctx.expression(1));
        return new BinaryExpr(BinaryExpr.Op.AND, left, right);
    }

    @Override
    public Expr visitOrExpr(MySQLParser.OrExprContext ctx) {
        Expr left = (Expr) visit(ctx.expression(0));
        Expr right = (Expr) visit(ctx.expression(1));
        return new BinaryExpr(BinaryExpr.Op.OR, left, right);
    }

    @Override
    public Expr visitNotExpr(MySQLParser.NotExprContext ctx) {
        return new UnaryExpr(UnaryExpr.Op.NOT, (Expr) visit(ctx.expression()));
    }

    @Override
    public Expr visitComparisonExpr(MySQLParser.ComparisonExprContext ctx) {
        Expr left = (Expr) visit(ctx.expression(0));
        Expr right = (Expr) visit(ctx.expression(1));
        BinaryExpr.Op op = resolveComparisonOp(ctx.comparisonOp());
        return new BinaryExpr(op, left, right);
    }

    @Override
    public Expr visitIsNullExpr(MySQLParser.IsNullExprContext ctx) {
        Expr operand = (Expr) visit(ctx.expression());
        boolean notNull = ctx.NOT() != null;
        return new IsNullExpr(operand, notNull);
    }

    @Override
    public Expr visitBetweenExpr(MySQLParser.BetweenExprContext ctx) {
        Expr operand = (Expr) visit(ctx.expression(0));
        Expr low = (Expr) visit(ctx.expression(1));
        Expr high = (Expr) visit(ctx.expression(2));
        Expr result = new BinaryExpr(BinaryExpr.Op.AND,
                new BinaryExpr(BinaryExpr.Op.GE, operand, low),
                new BinaryExpr(BinaryExpr.Op.LE, operand, high));
        if (ctx.NOT() != null) {
            result = new UnaryExpr(UnaryExpr.Op.NOT, result);
        }
        return result;
    }

    @Override
    public Expr visitInListExpr(MySQLParser.InListExprContext ctx) {
        Expr operand = (Expr) visit(ctx.expression());
        List<Expr> values = new ArrayList<>();
        for (MySQLParser.ExpressionContext exprCtx : ctx.expressionList().expression()) {
            values.add((Expr) visit(exprCtx));
        }
        return new InListExpr(operand, values, ctx.NOT() != null);
    }

    @Override
    public Expr visitLikeExpr(MySQLParser.LikeExprContext ctx) {
        Expr operand = (Expr) visit(ctx.expression(0));
        Expr pattern = (Expr) visit(ctx.expression(1));
        return new LikeExpr(operand, pattern, ctx.NOT() != null);
    }

    @Override
    public Expr visitCaseExpr(MySQLParser.CaseExprContext ctx) {
        List<CaseExpr.WhenClause> whenClauses = new ArrayList<>();
        for (MySQLParser.WhenClauseContext wc : ctx.whenClause()) {
            Expr condition = (Expr) visit(wc.expression(0));
            Expr result = (Expr) visit(wc.expression(1));
            whenClauses.add(new CaseExpr.WhenClause(condition, result));
        }
        Expr elseResult = ctx.expression() != null ? (Expr) visit(ctx.expression()) : null;
        return new CaseExpr(whenClauses, elseResult);
    }

    @Override
    public Expr visitCastExpr(MySQLParser.CastExprContext ctx) {
        Expr operand = (Expr) visit(ctx.expression());
        DataType targetType = resolveDataType(ctx.dataType());
        return new CastExpr(operand, targetType);
    }

    @Override
    public Expr visitAddSubExpr(MySQLParser.AddSubExprContext ctx) {
        Expr left = (Expr) visit(ctx.expression(0));
        Expr right = (Expr) visit(ctx.expression(1));
        BinaryExpr.Op op = ctx.PLUS() != null ? BinaryExpr.Op.ADD : BinaryExpr.Op.SUB;
        return new BinaryExpr(op, left, right);
    }

    @Override
    public Expr visitMulDivExpr(MySQLParser.MulDivExprContext ctx) {
        Expr left = (Expr) visit(ctx.expression(0));
        Expr right = (Expr) visit(ctx.expression(1));
        BinaryExpr.Op op = ctx.STAR() != null ? BinaryExpr.Op.MUL : BinaryExpr.Op.DIV;
        return new BinaryExpr(op, left, right);
    }

    @Override
    public Expr visitUnaryMinusExpr(MySQLParser.UnaryMinusExprContext ctx) {
        return new UnaryExpr(UnaryExpr.Op.MINUS, (Expr) visit(ctx.expression()));
    }

    @Override
    public Expr visitFunctionExpr(MySQLParser.FunctionExprContext ctx) {
        return (Expr) visit(ctx.functionCall());
    }

    @Override
    public Expr visitStarFunction(MySQLParser.StarFunctionContext ctx) {
        return new FunctionCallExpr(ctx.functionName().getText().toUpperCase(), true);
    }

    @Override
    public Expr visitRegularFunction(MySQLParser.RegularFunctionContext ctx) {
        String name = ctx.functionName().getText().toUpperCase();
        List<Expr> args = new ArrayList<>();
        if (ctx.expressionList() != null) {
            for (MySQLParser.ExpressionContext exprCtx : ctx.expressionList().expression()) {
                args.add((Expr) visit(exprCtx));
            }
        }
        return new FunctionCallExpr(name, args);
    }

    @Override
    public Expr visitColumnRefExpr(MySQLParser.ColumnRefExprContext ctx) {
        return (Expr) visit(ctx.columnRef());
    }

    @Override
    public Expr visitColumnRef(MySQLParser.ColumnRefContext ctx) {
        String colName = ctx.columnName().getText();
        String tableName = ctx.tableName() != null ? ctx.tableName().getText() : null;
        return new ColumnRef(tableName, colName);
    }

    @Override
    public Expr visitLiteralExpr(MySQLParser.LiteralExprContext ctx) {
        return (Expr) visit(ctx.literal());
    }

    @Override
    public Expr visitParenExpr(MySQLParser.ParenExprContext ctx) {
        return (Expr) visit(ctx.expression());
    }

    // ---------- Literals ----------
    @Override
    public Expr visitIntLiteral(MySQLParser.IntLiteralContext ctx) {
        return new LiteralExpr(ctx.getText());
    }

    @Override
    public Expr visitDecimalLiteral(MySQLParser.DecimalLiteralContext ctx) {
        return new LiteralExpr(ctx.getText());
    }

    @Override
    public Expr visitStringLiteral(MySQLParser.StringLiteralContext ctx) {
        return new LiteralExpr(ctx.getText());
    }

    @Override
    public Expr visitNullLiteral(MySQLParser.NullLiteralContext ctx) {
        return new LiteralExpr(null);
    }

    @Override
    public Expr visitTrueLiteral(MySQLParser.TrueLiteralContext ctx) {
        return new LiteralExpr("1");
    }

    @Override
    public Expr visitFalseLiteral(MySQLParser.FalseLiteralContext ctx) {
        return new LiteralExpr("0");
    }

    private BinaryExpr.Op resolveComparisonOp(MySQLParser.ComparisonOpContext ctx) {
        if (ctx.EQ() != null) return BinaryExpr.Op.EQ;
        if (ctx.NE() != null || ctx.NE2() != null) return BinaryExpr.Op.NE;
        if (ctx.LT() != null) return BinaryExpr.Op.LT;
        if (ctx.LE() != null) return BinaryExpr.Op.LE;
        if (ctx.GT() != null) return BinaryExpr.Op.GT;
        if (ctx.GE() != null) return BinaryExpr.Op.GE;
        throw new UnsupportedOperationException("Unknown comparison: " + ctx.getText());
    }
}
