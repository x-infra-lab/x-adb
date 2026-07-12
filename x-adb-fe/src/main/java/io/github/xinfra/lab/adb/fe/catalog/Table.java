package io.github.xinfra.lab.adb.fe.catalog;

import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class Table {

    private final long tableId;
    private final String name;
    private volatile TableSchema schema;
    private final KeysType keysType;
    private final List<String> keyColumns;
    private final DistributionInfo distributionInfo;
    private final List<Partition> partitions;
    private final int schemaHash;
    private volatile TableStatistics statistics;
    private volatile String colocateGroup;
    private volatile DynamicPartitionProperty dynamicPartitionProperty;
    private final List<MaterializedView> materializedViews = new ArrayList<>();
    private volatile String partitionColumn;

    public Table(long tableId, String name, TableSchema schema,
                 KeysType keysType, List<String> keyColumns,
                 DistributionInfo distributionInfo, int schemaHash) {
        this.tableId = tableId;
        this.name = name;
        this.schema = schema;
        this.keysType = keysType;
        this.keyColumns = keyColumns != null ? Collections.unmodifiableList(keyColumns) : Collections.emptyList();
        this.distributionInfo = distributionInfo;
        this.partitions = new ArrayList<>();
        this.schemaHash = schemaHash;
    }

    public long getTableId() { return tableId; }
    public String getName() { return name; }
    public TableSchema getSchema() { return schema; }
    public void setSchema(TableSchema schema) { this.schema = schema; }
    public KeysType getKeysType() { return keysType; }
    public List<String> getKeyColumns() { return keyColumns; }
    public DistributionInfo getDistributionInfo() { return distributionInfo; }
    public int getSchemaHash() { return schemaHash; }

    public TableStatistics getStatistics() {
        if (statistics == null) {
            statistics = new TableStatistics();
        }
        return statistics;
    }

    public void setStatistics(TableStatistics statistics) { this.statistics = statistics; }

    public String getColocateGroup() { return colocateGroup; }
    public void setColocateGroup(String colocateGroup) { this.colocateGroup = colocateGroup; }

    public DynamicPartitionProperty getDynamicPartitionProperty() { return dynamicPartitionProperty; }
    public void setDynamicPartitionProperty(DynamicPartitionProperty prop) { this.dynamicPartitionProperty = prop; }

    public String getPartitionColumn() { return partitionColumn; }
    public void setPartitionColumn(String partitionColumn) { this.partitionColumn = partitionColumn; }

    public boolean isRangePartitioned() { return partitionColumn != null; }

    @SuppressWarnings("unchecked")
    public Partition findPartitionForValue(Comparable value) {
        for (Partition p : partitions) {
            if (p.containsValue(value)) return p;
        }
        return null;
    }

    public List<MaterializedView> getMaterializedViews() { return materializedViews; }
    public void addMaterializedView(MaterializedView mv) { materializedViews.add(mv); }
    public MaterializedView getMaterializedView(String mvName) {
        for (MaterializedView mv : materializedViews) {
            if (mv.getMvName().equalsIgnoreCase(mvName)) return mv;
        }
        return null;
    }
    public void removeMaterializedView(String mvName) {
        materializedViews.removeIf(mv -> mv.getMvName().equalsIgnoreCase(mvName));
    }

    public List<Partition> getPartitions() {
        return Collections.unmodifiableList(partitions);
    }

    public void addPartition(Partition partition) {
        partitions.add(partition);
    }

    public Partition getPartition(String name) {
        for (Partition p : partitions) {
            if (p.getName().equals(name)) return p;
        }
        return null;
    }

    public void removePartition(String name) {
        partitions.removeIf(p -> p.getName().equals(name));
    }

    public List<Tablet> getAllTablets() {
        List<Tablet> all = new ArrayList<>();
        for (Partition p : partitions) {
            all.addAll(p.getTablets());
        }
        return all;
    }
}
