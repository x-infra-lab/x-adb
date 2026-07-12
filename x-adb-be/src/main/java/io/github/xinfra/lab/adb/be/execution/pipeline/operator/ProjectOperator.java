package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.Operator;
import io.github.xinfra.lab.adb.common.expr.ColumnRef;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.ExprEvaluator;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;

import java.util.List;

public class ProjectOperator implements Operator {

    private final List<Expr> projections;
    private final TableSchema inputSchema;
    private final TableSchema outputSchema;

    public ProjectOperator(List<Expr> projections, TableSchema inputSchema, TableSchema outputSchema) {
        this.projections = projections;
        this.inputSchema = inputSchema;
        this.outputSchema = outputSchema;
    }

    @Override
    public ColumnBatch process(ColumnBatch input) {
        if (input == null || input.getRowCount() == 0) return input;

        int rowCount = input.getRowCount();
        ColumnVector[] columns = new ColumnVector[projections.size()];

        for (int c = 0; c < projections.size(); c++) {
            Expr expr = projections.get(c);
            if (expr instanceof ColumnRef) {
                String colName = ((ColumnRef) expr).getColumnName();
                int idx = inputSchema.getColumnIndex(colName);
                columns[c] = input.getColumn(idx);
            } else {
                columns[c] = ExprEvaluator.evaluate(expr, input, inputSchema);
            }
        }
        return new ColumnBatch(outputSchema, columns, rowCount);
    }

    @Override
    public void close() {
    }
}
