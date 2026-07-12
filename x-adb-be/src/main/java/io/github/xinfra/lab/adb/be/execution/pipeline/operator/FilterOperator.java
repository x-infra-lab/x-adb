package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.Operator;
import io.github.xinfra.lab.adb.common.expr.BatchFilter;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;

public class FilterOperator implements Operator {

    private final Expr predicate;
    private final TableSchema schema;

    public FilterOperator(Expr predicate, TableSchema schema) {
        this.predicate = predicate;
        this.schema = schema;
    }

    @Override
    public ColumnBatch process(ColumnBatch input) {
        if (input == null || input.getRowCount() == 0) return input;
        return BatchFilter.filter(input, predicate, schema);
    }

    @Override
    public void close() {
    }
}
