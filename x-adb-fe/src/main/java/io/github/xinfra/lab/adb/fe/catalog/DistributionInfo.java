package io.github.xinfra.lab.adb.fe.catalog;

import java.util.Collections;
import java.util.List;

public class DistributionInfo {

    private final List<String> distributionColumns;
    private final int buckets;

    public DistributionInfo(List<String> distributionColumns, int buckets) {
        this.distributionColumns = Collections.unmodifiableList(distributionColumns);
        this.buckets = buckets;
    }

    public List<String> getDistributionColumns() { return distributionColumns; }
    public int getBuckets() { return buckets; }
}
