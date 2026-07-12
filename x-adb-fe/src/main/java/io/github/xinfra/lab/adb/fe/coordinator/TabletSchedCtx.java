package io.github.xinfra.lab.adb.fe.coordinator;

public class TabletSchedCtx implements Comparable<TabletSchedCtx> {

    public enum Type {
        REPLICA_MISSING,
        VERSION_INCOMPLETE,
        REDUNDANT,
        BALANCE
    }

    public enum Priority {
        VERY_HIGH(0),
        HIGH(1),
        NORMAL(2),
        LOW(3);

        private final int value;
        Priority(int value) { this.value = value; }
        public int getValue() { return value; }
    }

    private final long tabletId;
    private final String dbName;
    private final String tableName;
    private final Type type;
    private Priority priority;
    private final long createTime;
    private int schedFailedCount;
    private int expectedReplicaNum;
    private long destBackendId = -1;

    public TabletSchedCtx(long tabletId, String dbName, String tableName,
                           Type type, Priority priority, int expectedReplicaNum) {
        this.tabletId = tabletId;
        this.dbName = dbName;
        this.tableName = tableName;
        this.type = type;
        this.priority = priority;
        this.createTime = System.currentTimeMillis();
        this.schedFailedCount = 0;
        this.expectedReplicaNum = expectedReplicaNum;
    }

    public long getTabletId() { return tabletId; }
    public String getDbName() { return dbName; }
    public String getTableName() { return tableName; }
    public Type getType() { return type; }
    public Priority getPriority() { return priority; }
    public long getCreateTime() { return createTime; }
    public int getSchedFailedCount() { return schedFailedCount; }
    public int getExpectedReplicaNum() { return expectedReplicaNum; }
    public long getDestBackendId() { return destBackendId; }
    public void setDestBackendId(long destBackendId) { this.destBackendId = destBackendId; }

    public void incrementFailedCount() {
        schedFailedCount++;
        if (schedFailedCount >= 5 && priority.getValue() < Priority.LOW.getValue()) {
            priority = Priority.values()[priority.getValue() + 1];
        }
    }

    public void adjustPriorityForStarvation() {
        long elapsed = System.currentTimeMillis() - createTime;
        if (elapsed > 30 * 60 * 1000 && priority.getValue() > Priority.VERY_HIGH.getValue()) {
            priority = Priority.values()[priority.getValue() - 1];
        }
    }

    @Override
    public int compareTo(TabletSchedCtx other) {
        return Integer.compare(this.priority.getValue(), other.priority.getValue());
    }
}
