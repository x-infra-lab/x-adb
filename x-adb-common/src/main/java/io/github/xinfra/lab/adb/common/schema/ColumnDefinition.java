package io.github.xinfra.lab.adb.common.schema;

import io.github.xinfra.lab.adb.common.type.DataType;

import java.util.Objects;

public class ColumnDefinition {

    private final String name;
    private final DataType dataType;
    private final boolean nullable;
    private final String defaultValue;
    private final int maxLength;

    public ColumnDefinition(String name, DataType dataType) {
        this(name, dataType, true, null, 0);
    }

    public ColumnDefinition(String name, DataType dataType, boolean nullable,
                            String defaultValue, int maxLength) {
        this.name = Objects.requireNonNull(name);
        this.dataType = Objects.requireNonNull(dataType);
        this.nullable = nullable;
        this.defaultValue = defaultValue;
        this.maxLength = maxLength;
    }

    public String getName() {
        return name;
    }

    public DataType getDataType() {
        return dataType;
    }

    public boolean isNullable() {
        return nullable;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    public int getMaxLength() {
        return maxLength;
    }

    @Override
    public String toString() {
        return name + " " + dataType.getName();
    }
}
