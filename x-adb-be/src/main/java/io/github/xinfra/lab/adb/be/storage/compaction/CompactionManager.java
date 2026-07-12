package io.github.xinfra.lab.adb.be.storage.compaction;

import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataReader;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataWriter;
import io.github.xinfra.lab.adb.be.storage.tablet.Rowset;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletMeta;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class CompactionManager {

    private static final Logger LOG = LoggerFactory.getLogger(CompactionManager.class);

    static final int CUMULATIVE_MIN_ROWSETS = 5;
    static final int CUMULATIVE_MAX_ROWSETS = 1000;
    private static final double BASE_COMPACTION_SIZE_RATIO = 0.3;
    static final int BASE_COMPACTION_MIN_ROWSETS = 5;

    private final TabletManager tabletManager;

    public CompactionManager(TabletManager tabletManager) {
        this.tabletManager = tabletManager;
    }

    public boolean doCumulativeCompaction(long tabletId) {
        try {
            List<Rowset> candidates = selectCumulativeCandidates(tabletId);
            if (candidates.size() < CUMULATIVE_MIN_ROWSETS) {
                return false;
            }

            if (candidates.size() > CUMULATIVE_MAX_ROWSETS) {
                candidates = candidates.subList(0, CUMULATIVE_MAX_ROWSETS);
            }

            return doCompaction(tabletId, candidates);
        } catch (Exception e) {
            LOG.error("Cumulative compaction failed for tablet {}", tabletId, e);
            return false;
        }
    }

    public boolean doBaseCompaction(long tabletId) {
        try {
            List<Rowset> allVisible = getVisibleRowsetsSorted(tabletId);
            if (allVisible.isEmpty()) return false;

            Rowset baseRowset = null;
            List<Rowset> cumulativeRowsets = new ArrayList<>();
            for (Rowset rs : allVisible) {
                if (!rs.isSingleVersion()) {
                    if (baseRowset == null || rs.getStartVersion() < baseRowset.getStartVersion()) {
                        if (baseRowset != null) {
                            cumulativeRowsets.add(baseRowset);
                        }
                        baseRowset = rs;
                    } else {
                        cumulativeRowsets.add(rs);
                    }
                } else {
                    cumulativeRowsets.add(rs);
                }
            }

            if (cumulativeRowsets.size() < BASE_COMPACTION_MIN_ROWSETS) {
                return false;
            }

            if (baseRowset != null) {
                long cumulativeSize = 0;
                for (Rowset rs : cumulativeRowsets) {
                    cumulativeSize += rs.getFileSize();
                }
                if (cumulativeSize < baseRowset.getFileSize() * BASE_COMPACTION_SIZE_RATIO) {
                    return false;
                }
            }

            List<Rowset> candidates = new ArrayList<>();
            if (baseRowset != null) {
                candidates.add(baseRowset);
            }
            candidates.addAll(cumulativeRowsets);
            candidates.sort(Comparator.comparingLong(Rowset::getStartVersion));

            return doCompaction(tabletId, candidates);
        } catch (Exception e) {
            LOG.error("Base compaction failed for tablet {}", tabletId, e);
            return false;
        }
    }

    private boolean doCompaction(long tabletId, List<Rowset> candidates) throws Exception {
        TabletMeta meta = tabletManager.getTabletMeta(tabletId);
        TableSchema schema = meta.getSchema();

        List<ColumnBatch> allBatches = new ArrayList<>();
        for (Rowset rs : candidates) {
            List<ColumnBatch> batches = ParquetDataReader.read(
                    rs.getFilePath(), schema, null, null, -1);
            allBatches.addAll(batches);
        }

        long minVersion = Long.MAX_VALUE;
        long maxVersion = Long.MIN_VALUE;
        for (Rowset rs : candidates) {
            if (rs.getStartVersion() < minVersion) minVersion = rs.getStartVersion();
            if (rs.getEndVersion() > maxVersion) maxVersion = rs.getEndVersion();
        }

        String dataDir = tabletManager.getDataDir();
        String outputPath = dataDir + File.separator +
                "rowset_v" + minVersion + "_v" + maxVersion + "_" +
                System.currentTimeMillis() + ".parquet";

        long totalRows = 0;
        if (!allBatches.isEmpty()) {
            totalRows = ParquetDataWriter.write(outputPath, schema, allBatches);
        }

        long rowsetId = tabletManager.nextRowsetId();
        Rowset newRowset = new Rowset(rowsetId, -1, outputPath, totalRows,
                minVersion, maxVersion);
        newRowset.setState(Rowset.State.VISIBLE);

        File outputFile = new File(outputPath);
        if (outputFile.exists()) {
            newRowset.setFileSize(outputFile.length());
        }

        tabletManager.replaceRowsets(tabletId, candidates, newRowset);

        moveToTrash(candidates);

        LOG.info("Compaction completed for tablet {}: merged {} rowsets [v{},v{}] -> {} rows",
                tabletId, candidates.size(), minVersion, maxVersion, totalRows);
        return true;
    }

    List<Rowset> selectCumulativeCandidates(long tabletId) {
        List<Rowset> allVisible = getVisibleRowsetsSorted(tabletId);
        List<Rowset> candidates = new ArrayList<>();
        for (Rowset rs : allVisible) {
            if (rs.isSingleVersion()) {
                candidates.add(rs);
            }
        }
        return candidates;
    }

    private List<Rowset> getVisibleRowsetsSorted(long tabletId) {
        List<Rowset> all = tabletManager.getAllRowsets(tabletId);
        List<Rowset> visible = new ArrayList<>();
        for (Rowset rs : all) {
            if (rs.getState() == Rowset.State.VISIBLE) {
                visible.add(rs);
            }
        }
        visible.sort(Comparator.comparingLong(Rowset::getStartVersion));
        return visible;
    }

    private void moveToTrash(List<Rowset> rowsets) {
        String trashDir = tabletManager.getDataDir() + File.separator + "trash";
        new File(trashDir).mkdirs();

        for (Rowset rs : rowsets) {
            File src = new File(rs.getFilePath());
            if (src.exists()) {
                File dest = new File(trashDir, src.getName() + "." + System.currentTimeMillis());
                if (!src.renameTo(dest)) {
                    LOG.warn("Failed to move {} to trash", rs.getFilePath());
                }
            }
        }
    }

    public int computeCompactionScore(long tabletId) {
        List<Rowset> visible = getVisibleRowsetsSorted(tabletId);
        int singleVersionCount = 0;
        for (Rowset rs : visible) {
            if (rs.isSingleVersion()) {
                singleVersionCount++;
            }
        }
        return singleVersionCount;
    }
}
