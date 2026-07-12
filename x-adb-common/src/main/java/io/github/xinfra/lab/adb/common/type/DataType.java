package io.github.xinfra.lab.adb.common.type;

public enum DataType {
    BOOLEAN("BOOLEAN", 1),
    INT("INT", 4),
    BIGINT("BIGINT", 8),
    FLOAT("FLOAT", 4),
    DOUBLE("DOUBLE", 8),
    VARCHAR("VARCHAR", -1),
    DATE("DATE", 4),
    TIMESTAMP("TIMESTAMP", 8),
    DECIMAL("DECIMAL", -1);

    private final String name;
    private final int fixedSize;

    DataType(String name, int fixedSize) {
        this.name = name;
        this.fixedSize = fixedSize;
    }

    public String getName() {
        return name;
    }

    public int getFixedSize() {
        return fixedSize;
    }

    public boolean isFixedLength() {
        return fixedSize > 0;
    }

    public boolean isNumeric() {
        return this == INT || this == BIGINT || this == FLOAT || this == DOUBLE
                || this == DATE || this == TIMESTAMP;
    }
}
