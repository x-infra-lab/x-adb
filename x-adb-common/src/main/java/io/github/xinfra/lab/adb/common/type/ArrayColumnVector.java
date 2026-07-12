package io.github.xinfra.lab.adb.common.type;

import java.util.Arrays;

public class ArrayColumnVector implements ColumnVector {

    private final DataType dataType;
    private boolean[] nullFlags;
    private int[] intValues;
    private long[] longValues;
    private float[] floatValues;
    private double[] doubleValues;
    private boolean[] boolValues;
    private String[] stringValues;
    private byte[][] bytesValues;
    private int count;

    public ArrayColumnVector(DataType dataType, int initialCapacity) {
        this.dataType = dataType;
        this.nullFlags = new boolean[initialCapacity];
        int cap = Math.max(initialCapacity, 16);
        switch (dataType) {
            case BOOLEAN:
                boolValues = new boolean[cap];
                break;
            case INT:
            case DATE:
                intValues = new int[cap];
                break;
            case BIGINT:
            case TIMESTAMP:
                longValues = new long[cap];
                break;
            case FLOAT:
                floatValues = new float[cap];
                break;
            case DOUBLE:
                doubleValues = new double[cap];
                break;
            case VARCHAR:
                stringValues = new String[cap];
                break;
            case DECIMAL:
                bytesValues = new byte[cap][];
                break;
        }
        this.count = 0;
    }

    @Override
    public DataType getDataType() {
        return dataType;
    }

    @Override
    public int size() {
        return count;
    }

    @Override
    public boolean isNull(int index) {
        return nullFlags[index];
    }

    @Override
    public boolean getBoolean(int index) {
        return boolValues[index];
    }

    @Override
    public int getInt(int index) {
        return intValues[index];
    }

    @Override
    public long getLong(int index) {
        return longValues[index];
    }

    @Override
    public float getFloat(int index) {
        return floatValues[index];
    }

    @Override
    public double getDouble(int index) {
        return doubleValues[index];
    }

    @Override
    public String getString(int index) {
        return stringValues[index];
    }

    @Override
    public byte[] getBytes(int index) {
        return bytesValues[index];
    }

    @Override
    public void appendNull() {
        ensureCapacity();
        nullFlags[count] = true;
        count++;
    }

    @Override
    public void appendBoolean(boolean value) {
        ensureCapacity();
        nullFlags[count] = false;
        boolValues[count] = value;
        count++;
    }

    @Override
    public void appendInt(int value) {
        ensureCapacity();
        nullFlags[count] = false;
        intValues[count] = value;
        count++;
    }

    @Override
    public void appendLong(long value) {
        ensureCapacity();
        nullFlags[count] = false;
        longValues[count] = value;
        count++;
    }

    @Override
    public void appendFloat(float value) {
        ensureCapacity();
        nullFlags[count] = false;
        floatValues[count] = value;
        count++;
    }

    @Override
    public void appendDouble(double value) {
        ensureCapacity();
        nullFlags[count] = false;
        doubleValues[count] = value;
        count++;
    }

    @Override
    public void appendString(String value) {
        ensureCapacity();
        nullFlags[count] = false;
        stringValues[count] = value;
        count++;
    }

    @Override
    public void appendBytes(byte[] value) {
        ensureCapacity();
        nullFlags[count] = false;
        bytesValues[count] = value;
        count++;
    }

    private void ensureCapacity() {
        if (count >= nullFlags.length) {
            int newCap = nullFlags.length * 2;
            nullFlags = Arrays.copyOf(nullFlags, newCap);
            if (boolValues != null) boolValues = Arrays.copyOf(boolValues, newCap);
            if (intValues != null) intValues = Arrays.copyOf(intValues, newCap);
            if (longValues != null) longValues = Arrays.copyOf(longValues, newCap);
            if (floatValues != null) floatValues = Arrays.copyOf(floatValues, newCap);
            if (doubleValues != null) doubleValues = Arrays.copyOf(doubleValues, newCap);
            if (stringValues != null) stringValues = Arrays.copyOf(stringValues, newCap);
            if (bytesValues != null) bytesValues = Arrays.copyOf(bytesValues, newCap);
        }
    }
}
