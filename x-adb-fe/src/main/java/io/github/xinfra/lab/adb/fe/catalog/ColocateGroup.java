package io.github.xinfra.lab.adb.fe.catalog;

import io.github.xinfra.lab.adb.common.type.DataType;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class ColocateGroup {

    private final long groupId;
    private final String groupName;
    private final List<DataType> distributionColumnTypes;
    private final int buckets;
    private final CopyOnWriteArrayList<Long> tableIds;

    public ColocateGroup(long groupId, String groupName,
                         List<DataType> distributionColumnTypes, int buckets) {
        this.groupId = groupId;
        this.groupName = groupName;
        this.distributionColumnTypes = Collections.unmodifiableList(distributionColumnTypes);
        this.buckets = buckets;
        this.tableIds = new CopyOnWriteArrayList<>();
    }

    public long getGroupId() { return groupId; }
    public String getGroupName() { return groupName; }
    public List<DataType> getDistributionColumnTypes() { return distributionColumnTypes; }
    public int getBuckets() { return buckets; }
    public List<Long> getTableIds() { return Collections.unmodifiableList(tableIds); }

    public void addTable(long tableId) {
        if (!tableIds.contains(tableId)) {
            tableIds.add(tableId);
        }
    }

    public void removeTable(long tableId) {
        tableIds.remove(tableId);
    }

    public boolean isCompatible(List<DataType> otherColumnTypes, int otherBuckets) {
        if (this.buckets != otherBuckets) return false;
        if (this.distributionColumnTypes.size() != otherColumnTypes.size()) return false;
        for (int i = 0; i < distributionColumnTypes.size(); i++) {
            if (distributionColumnTypes.get(i) != otherColumnTypes.get(i)) return false;
        }
        return true;
    }
}
