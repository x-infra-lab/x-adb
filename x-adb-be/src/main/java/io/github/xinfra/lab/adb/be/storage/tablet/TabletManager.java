package io.github.xinfra.lab.adb.be.storage.tablet;

import io.github.xinfra.lab.adb.be.storage.memtable.MemTable;
import io.github.xinfra.lab.adb.common.exception.StorageException;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class TabletManager {

    private static final Logger LOG = LoggerFactory.getLogger(TabletManager.class);

    private final ConcurrentHashMap<Long, TabletMeta> tablets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, List<Rowset>> tabletRowsets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, MemTable> memTables = new ConcurrentHashMap<>();
    private final AtomicLong rowsetIdGen = new AtomicLong(0);
    private final String dataDir;

    public TabletManager(String dataDir) {
        this.dataDir = dataDir;
    }

    public void createTablet(long tabletId, TableSchema schema, KeysType keysType, int schemaHash)
            throws StorageException {
        createTablet(tabletId, schema, keysType, schemaHash, Collections.emptyMap());
    }

    public void createTablet(long tabletId, TableSchema schema, KeysType keysType, int schemaHash,
                              Map<String, String> properties) throws StorageException {
        createTablet(tabletId, schema, keysType, schemaHash, properties, Collections.emptyList());
    }

    public void createTablet(long tabletId, TableSchema schema, KeysType keysType, int schemaHash,
                              Map<String, String> properties, List<String> keyColumns) throws StorageException {
        if (tablets.containsKey(tabletId)) {
            throw new StorageException("Tablet already exists: " + tabletId);
        }
        tablets.put(tabletId, new TabletMeta(tabletId, schema, keysType, schemaHash, properties, keyColumns));
        tabletRowsets.put(tabletId, new ArrayList<>());
        LOG.info("Created tablet: {}", tabletId);
    }

    public void dropTablet(long tabletId) throws StorageException {
        if (!tablets.containsKey(tabletId)) {
            throw new StorageException("Tablet not found: " + tabletId);
        }
        tablets.remove(tabletId);
        tabletRowsets.remove(tabletId);
        LOG.info("Dropped tablet: {}", tabletId);
    }

    public void alterTabletSchema(long tabletId, TableSchema newSchema) throws StorageException {
        TabletMeta meta = tablets.get(tabletId);
        if (meta == null) throw new StorageException("Tablet not found: " + tabletId);
        meta.setSchema(newSchema);
        LOG.info("Altered tablet {} schema to {} columns", tabletId, newSchema.getColumnCount());
    }

    public void truncateTablet(long tabletId) throws StorageException {
        TabletMeta meta = tablets.get(tabletId);
        if (meta == null) throw new StorageException("Tablet not found: " + tabletId);
        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets != null) {
            rowsets.clear();
        }
        LOG.info("Truncated tablet: {}", tabletId);
    }

    public TabletMeta getTabletMeta(long tabletId) throws StorageException {
        TabletMeta meta = tablets.get(tabletId);
        if (meta == null) throw new StorageException("Tablet not found: " + tabletId);
        return meta;
    }

    public MemTable getOrCreateMemTable(long tabletId, long txnId) {
        String key = tabletId + "_" + txnId;
        return memTables.computeIfAbsent(key, k -> new MemTable(tabletId, txnId));
    }

    public Rowset commitMemTable(long tabletId, long txnId, String filePath, long numRows) {
        String key = tabletId + "_" + txnId;
        memTables.remove(key);

        long rowsetId = rowsetIdGen.incrementAndGet();
        Rowset rowset = new Rowset(rowsetId, txnId, filePath, numRows);

        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets != null) {
            synchronized (rowsets) {
                rowsets.add(rowset);
            }
        }
        return rowset;
    }

    public Rowset commitMutation(long tabletId, long txnId, String filePath, long numRows)
            throws StorageException {
        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets == null) throw new StorageException("Tablet not found: " + tabletId);

        long rowsetId = rowsetIdGen.incrementAndGet();
        Rowset rowset = new Rowset(rowsetId, txnId, filePath, numRows);

        synchronized (rowsets) {
            for (Rowset rs : rowsets) {
                if (rs.getState() == Rowset.State.VISIBLE) {
                    rs.setState(Rowset.State.REPLACED);
                }
            }
            rowsets.add(rowset);
        }
        return rowset;
    }

    public void publishVersion(long tabletId, long txnId, long version) throws StorageException {
        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets == null) throw new StorageException("Tablet not found: " + tabletId);

        synchronized (rowsets) {
            for (Rowset rs : rowsets) {
                if (rs.getTxnId() == txnId && rs.getState() == Rowset.State.COMMITTED) {
                    rs.setState(Rowset.State.VISIBLE);
                    rs.setVersion(version);
                }
            }
        }
    }

    public List<Rowset> getVisibleRowsets(long tabletId, long version) {
        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets == null) return new ArrayList<>();

        List<Rowset> visible = new ArrayList<>();
        synchronized (rowsets) {
            for (Rowset rs : rowsets) {
                if (rs.getState() == Rowset.State.VISIBLE && rs.getVersion() <= version) {
                    visible.add(rs);
                }
            }
        }
        return visible;
    }

    public List<Rowset> getAllRowsets(long tabletId) {
        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets == null) return new ArrayList<>();
        synchronized (rowsets) {
            return new ArrayList<>(rowsets);
        }
    }

    public void replaceRowsets(long tabletId, List<Rowset> oldRowsets, Rowset newRowset)
            throws StorageException {
        List<Rowset> rowsets = tabletRowsets.get(tabletId);
        if (rowsets == null) throw new StorageException("Tablet not found: " + tabletId);

        Set<Long> oldIds = ConcurrentHashMap.newKeySet();
        for (Rowset rs : oldRowsets) {
            oldIds.add(rs.getRowsetId());
        }

        synchronized (rowsets) {
            for (Rowset rs : rowsets) {
                if (oldIds.contains(rs.getRowsetId())) {
                    rs.setState(Rowset.State.REPLACED);
                }
            }
            rowsets.add(newRowset);
        }
    }

    public Set<Long> getTabletIds() {
        return Collections.unmodifiableSet(tablets.keySet());
    }

    public long nextRowsetId() {
        return rowsetIdGen.incrementAndGet();
    }

    public int getTabletCount() {
        return tablets.size();
    }

    public String getDataDir() {
        return dataDir;
    }
}
