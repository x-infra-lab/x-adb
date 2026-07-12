package io.github.xinfra.lab.adb.fe.catalog;

public class ColumnStatistics {

    private final String columnName;
    private long ndv;
    private long nullCount;
    private String minValue;
    private String maxValue;
    private double avgSize;

    public ColumnStatistics(String columnName) {
        this.columnName = columnName;
    }

    public ColumnStatistics(String columnName, long ndv, long nullCount,
                            String minValue, String maxValue, double avgSize) {
        this.columnName = columnName;
        this.ndv = ndv;
        this.nullCount = nullCount;
        this.minValue = minValue;
        this.maxValue = maxValue;
        this.avgSize = avgSize;
    }

    public String getColumnName() { return columnName; }
    public long getNdv() { return ndv; }
    public void setNdv(long ndv) { this.ndv = ndv; }
    public long getNullCount() { return nullCount; }
    public void setNullCount(long nullCount) { this.nullCount = nullCount; }
    public String getMinValue() { return minValue; }
    public void setMinValue(String minValue) { this.minValue = minValue; }
    public String getMaxValue() { return maxValue; }
    public void setMaxValue(String maxValue) { this.maxValue = maxValue; }
    public double getAvgSize() { return avgSize; }
    public void setAvgSize(double avgSize) { this.avgSize = avgSize; }
}
