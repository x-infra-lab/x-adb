package io.github.xinfra.lab.adb.fe.catalog;

import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;

import java.util.Collections;
import java.util.List;

public class MaterializedView {

    private final long mvId;
    private final String mvName;
    private final long baseTableId;
    private final TableSchema mvSchema;
    private final List<String> groupByColumns;
    private final List<AggregateSpec> aggregates;
    private Table mvTable;

    public MaterializedView(long mvId, String mvName, long baseTableId,
                            TableSchema mvSchema, List<String> groupByColumns,
                            List<AggregateSpec> aggregates) {
        this.mvId = mvId;
        this.mvName = mvName;
        this.baseTableId = baseTableId;
        this.mvSchema = mvSchema;
        this.groupByColumns = Collections.unmodifiableList(groupByColumns);
        this.aggregates = Collections.unmodifiableList(aggregates);
    }

    public long getMvId() { return mvId; }
    public String getMvName() { return mvName; }
    public long getBaseTableId() { return baseTableId; }
    public TableSchema getMvSchema() { return mvSchema; }
    public List<String> getGroupByColumns() { return groupByColumns; }
    public List<AggregateSpec> getAggregates() { return aggregates; }
    public Table getMvTable() { return mvTable; }
    public void setMvTable(Table mvTable) { this.mvTable = mvTable; }

    public boolean canAnswer(List<String> queryGroupBy, List<String> queryAggFunctions) {
        for (String col : groupByColumns) {
            boolean found = false;
            for (String qCol : queryGroupBy) {
                if (col.equalsIgnoreCase(qCol)) { found = true; break; }
            }
            if (!found) return false;
        }

        for (String fn : queryAggFunctions) {
            boolean found = false;
            for (AggregateSpec agg : aggregates) {
                if (agg.matches(fn)) { found = true; break; }
            }
            if (!found) return false;
        }
        return true;
    }

    public static class AggregateSpec {
        private final String functionName;
        private final String sourceColumn;
        private final String mvColumn;

        public AggregateSpec(String functionName, String sourceColumn, String mvColumn) {
            this.functionName = functionName;
            this.sourceColumn = sourceColumn;
            this.mvColumn = mvColumn;
        }

        public String getFunctionName() { return functionName; }
        public String getSourceColumn() { return sourceColumn; }
        public String getMvColumn() { return mvColumn; }

        public boolean matches(String queryAggDesc) {
            String desc = functionName + "(" + (sourceColumn != null ? sourceColumn : "*") + ")";
            return desc.equalsIgnoreCase(queryAggDesc);
        }
    }
}
