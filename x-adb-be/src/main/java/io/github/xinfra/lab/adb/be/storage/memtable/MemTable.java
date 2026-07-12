package io.github.xinfra.lab.adb.be.storage.memtable;

import io.github.xinfra.lab.adb.common.type.ColumnBatch;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class MemTable {

    private final long tabletId;
    private final long txnId;
    private final List<ColumnBatch> batches;
    private long totalRows;

    public MemTable(long tabletId, long txnId) {
        this.tabletId = tabletId;
        this.txnId = txnId;
        this.batches = new ArrayList<>();
        this.totalRows = 0;
    }

    public synchronized void addBatch(ColumnBatch batch) {
        batches.add(batch);
        totalRows += batch.getRowCount();
    }

    public synchronized List<ColumnBatch> getBatches() {
        return Collections.unmodifiableList(new ArrayList<>(batches));
    }

    public long getTabletId() { return tabletId; }
    public long getTxnId() { return txnId; }
    public long getTotalRows() { return totalRows; }
}
