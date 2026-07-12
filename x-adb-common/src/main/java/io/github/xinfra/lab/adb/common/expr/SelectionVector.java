package io.github.xinfra.lab.adb.common.expr;

import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;

public class SelectionVector {

    private final boolean[] selected;
    private final int selectedCount;

    private SelectionVector(boolean[] selected, int selectedCount) {
        this.selected = selected;
        this.selectedCount = selectedCount;
    }

    public static SelectionVector fromPredicate(Expr predicate, ColumnBatch batch, TableSchema schema) {
        ColumnVector result = ExprEvaluator.evaluate(predicate, batch, schema);
        if (result.getDataType() != DataType.BOOLEAN) {
            throw new IllegalArgumentException("Predicate must evaluate to BOOLEAN, got: " + result.getDataType());
        }

        int rowCount = batch.getRowCount();
        boolean[] selected = new boolean[rowCount];
        int count = 0;
        for (int i = 0; i < rowCount; i++) {
            selected[i] = !result.isNull(i) && result.getBoolean(i);
            if (selected[i]) count++;
        }
        return new SelectionVector(selected, count);
    }

    public static SelectionVector selectAll(int rowCount) {
        boolean[] selected = new boolean[rowCount];
        for (int i = 0; i < rowCount; i++) {
            selected[i] = true;
        }
        return new SelectionVector(selected, rowCount);
    }

    public boolean isSelected(int rowIndex) {
        return selected[rowIndex];
    }

    public int getSelectedCount() {
        return selectedCount;
    }

    public int getTotalCount() {
        return selected.length;
    }

    public boolean isAllSelected() {
        return selectedCount == selected.length;
    }

    public boolean isNoneSelected() {
        return selectedCount == 0;
    }
}
