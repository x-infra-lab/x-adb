package io.github.xinfra.lab.adb.fe.catalog;

import java.util.concurrent.ConcurrentHashMap;

public class TableStatistics {

    private volatile long rowCount;
    private volatile long dataSize;
    private volatile long lastAnalyzeTime;
    private final ConcurrentHashMap<String, ColumnStatistics> columnStats = new ConcurrentHashMap<>();

    public long getRowCount() { return rowCount; }
    public void setRowCount(long rowCount) { this.rowCount = rowCount; }

    public long getDataSize() { return dataSize; }
    public void setDataSize(long dataSize) { this.dataSize = dataSize; }

    public long getLastAnalyzeTime() { return lastAnalyzeTime; }
    public void setLastAnalyzeTime(long lastAnalyzeTime) { this.lastAnalyzeTime = lastAnalyzeTime; }

    public ColumnStatistics getColumnStats(String columnName) {
        return columnStats.get(columnName);
    }

    public void setColumnStats(String columnName, ColumnStatistics stats) {
        columnStats.put(columnName, stats);
    }

    public boolean hasColumnStats(String columnName) {
        return columnStats.containsKey(columnName);
    }

    public boolean hasStats() {
        return lastAnalyzeTime > 0 || rowCount > 0;
    }
}
