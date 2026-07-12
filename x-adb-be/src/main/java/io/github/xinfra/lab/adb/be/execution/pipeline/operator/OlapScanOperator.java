package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.SourceOperator;
import io.github.xinfra.lab.adb.be.storage.parquet.MergeOnReadScanner;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataReader;
import io.github.xinfra.lab.adb.be.storage.tablet.Rowset;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletMeta;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;

public class OlapScanOperator implements SourceOperator {

    private static final Logger LOG = LoggerFactory.getLogger(OlapScanOperator.class);

    private final TabletMeta tabletMeta;
    private final List<Rowset> rowsets;
    private final List<String> requiredColumns;
    private final Expr predicate;
    private final long limit;

    private final Queue<ColumnBatch> pendingBatches = new ArrayDeque<>();
    private final boolean needsMerge;
    private int rowsetIndex;
    private long totalRows;
    private boolean exhausted;
    private boolean mergeLoaded;

    public OlapScanOperator(TabletMeta tabletMeta, List<Rowset> rowsets,
                            List<String> requiredColumns, Expr predicate, long limit) {
        this.tabletMeta = tabletMeta;
        this.rowsets = rowsets;
        this.requiredColumns = requiredColumns;
        this.predicate = predicate;
        this.limit = limit;
        this.rowsetIndex = 0;
        this.totalRows = 0;
        this.exhausted = false;
        this.mergeLoaded = false;
        this.needsMerge = tabletMeta.getKeysType() != KeysType.DUPLICATE_KEYS
                && !tabletMeta.getKeyColumns().isEmpty()
                && rowsets.size() > 1;
    }

    @Override
    public boolean hasNext() {
        if (!pendingBatches.isEmpty()) return true;
        if (exhausted) return false;
        loadNextBatches();
        return !pendingBatches.isEmpty();
    }

    @Override
    public ColumnBatch getNext() {
        if (!hasNext()) return null;
        ColumnBatch batch = pendingBatches.poll();
        if (batch != null) {
            totalRows += batch.getRowCount();
        }
        return batch;
    }

    private void loadNextBatches() {
        if (needsMerge && !mergeLoaded) {
            loadWithMerge();
            return;
        }

        if (needsMerge && mergeLoaded) {
            exhausted = true;
            return;
        }

        while (rowsetIndex < rowsets.size()) {
            if (limit > 0 && totalRows >= limit) {
                exhausted = true;
                return;
            }

            Rowset rowset = rowsets.get(rowsetIndex++);
            try {
                long remainingLimit = limit > 0 ? limit - totalRows : -1;
                List<ColumnBatch> batches = ParquetDataReader.read(
                        rowset.getFilePath(), tabletMeta.getSchema(),
                        requiredColumns, predicate, remainingLimit);

                for (ColumnBatch batch : batches) {
                    if (batch.getRowCount() > 0) {
                        pendingBatches.add(batch);
                    }
                }

                if (!pendingBatches.isEmpty()) return;
            } catch (Exception e) {
                LOG.error("Failed to read rowset {}", rowset.getFilePath(), e);
                throw new RuntimeException("Scan failed: " + e.getMessage(), e);
            }
        }
        exhausted = true;
    }

    private void loadWithMerge() {
        mergeLoaded = true;
        try {
            List<List<ColumnBatch>> allRowsetBatches = new ArrayList<>();
            for (Rowset rowset : rowsets) {
                List<ColumnBatch> batches = ParquetDataReader.read(
                        rowset.getFilePath(), tabletMeta.getSchema(),
                        null, predicate, -1);
                allRowsetBatches.add(batches);
            }

            List<ColumnBatch> merged = MergeOnReadScanner.merge(
                    allRowsetBatches, tabletMeta.getSchema(),
                    tabletMeta.getKeyColumns(), tabletMeta.getKeysType());

            boolean needsProject = requiredColumns != null
                    && requiredColumns.size() < tabletMeta.getSchema().getColumnCount();
            for (ColumnBatch batch : merged) {
                if (batch.getRowCount() > 0) {
                    if (needsProject) {
                        batch = projectBatch(batch, tabletMeta.getSchema(), requiredColumns);
                    }
                    pendingBatches.add(batch);
                }
            }
        } catch (Exception e) {
            LOG.error("Merge-on-read failed", e);
            throw new RuntimeException("Merge scan failed: " + e.getMessage(), e);
        }
        if (pendingBatches.isEmpty()) {
            exhausted = true;
        }
    }

    private ColumnBatch projectBatch(ColumnBatch batch, io.github.xinfra.lab.adb.common.schema.TableSchema fullSchema,
                                      List<String> columns) {
        io.github.xinfra.lab.adb.common.schema.TableSchema projectedSchema = fullSchema.project(columns);
        io.github.xinfra.lab.adb.common.type.ColumnVector[] projected =
                new io.github.xinfra.lab.adb.common.type.ColumnVector[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            int srcIdx = fullSchema.getColumnIndex(columns.get(i));
            projected[i] = batch.getColumn(srcIdx);
        }
        return new ColumnBatch(projectedSchema, projected, batch.getRowCount());
    }

    @Override
    public void close() {
        pendingBatches.clear();
    }
}
