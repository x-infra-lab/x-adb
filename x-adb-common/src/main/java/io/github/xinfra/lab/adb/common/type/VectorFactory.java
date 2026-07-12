package io.github.xinfra.lab.adb.common.type;

public final class VectorFactory {

    private VectorFactory() {
    }

    public static ColumnVector create(DataType dataType, int initialCapacity) {
        return new ArrayColumnVector(dataType, Math.max(initialCapacity, 1));
    }
}
