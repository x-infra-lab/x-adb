package io.github.xinfra.lab.adb.common.type;

public interface ColumnVector {

    DataType getDataType();

    int size();

    boolean isNull(int index);

    boolean getBoolean(int index);

    int getInt(int index);

    long getLong(int index);

    float getFloat(int index);

    double getDouble(int index);

    String getString(int index);

    byte[] getBytes(int index);

    void appendNull();

    void appendBoolean(boolean value);

    void appendInt(int value);

    void appendLong(long value);

    void appendFloat(float value);

    void appendDouble(double value);

    void appendString(String value);

    void appendBytes(byte[] value);
}
