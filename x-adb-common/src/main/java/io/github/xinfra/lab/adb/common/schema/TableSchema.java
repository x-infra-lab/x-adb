package io.github.xinfra.lab.adb.common.schema;

import io.github.xinfra.lab.adb.common.type.DataType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class TableSchema {

    private final List<ColumnDefinition> columns;
    private final Map<String, Integer> nameToIndex;

    private TableSchema(List<ColumnDefinition> columns) {
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        this.nameToIndex = new LinkedHashMap<>();
        for (int i = 0; i < columns.size(); i++) {
            nameToIndex.put(columns.get(i).getName().toLowerCase(), i);
        }
    }

    public List<ColumnDefinition> getColumns() {
        return columns;
    }

    public int getColumnCount() {
        return columns.size();
    }

    public ColumnDefinition getColumn(int index) {
        return columns.get(index);
    }

    public ColumnDefinition getColumn(String name) {
        Integer idx = nameToIndex.get(name.toLowerCase());
        if (idx == null) {
            throw new IllegalArgumentException("Column not found: " + name);
        }
        return columns.get(idx);
    }

    public int getColumnIndex(String name) {
        Integer idx = nameToIndex.get(name.toLowerCase());
        if (idx == null) {
            throw new IllegalArgumentException("Column not found: " + name);
        }
        return idx;
    }

    public boolean hasColumn(String name) {
        return nameToIndex.containsKey(name.toLowerCase());
    }

    public TableSchema project(List<String> columnNames) {
        Builder builder = builder();
        for (String name : columnNames) {
            builder.addColumn(getColumn(name));
        }
        return builder.build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private final List<ColumnDefinition> columns = new ArrayList<>();

        public Builder addColumn(String name, DataType dataType) {
            columns.add(new ColumnDefinition(name, dataType));
            return this;
        }

        public Builder addColumn(ColumnDefinition column) {
            columns.add(column);
            return this;
        }

        public TableSchema build() {
            return new TableSchema(columns);
        }
    }
}
