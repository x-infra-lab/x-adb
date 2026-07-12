package io.github.xinfra.lab.adb.fe.catalog;

import io.github.xinfra.lab.adb.common.exception.MetaException;
import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.fe.editlog.EditLog;
import io.github.xinfra.lab.adb.fe.editlog.EditLogOpType;
import io.github.xinfra.lab.adb.fe.editlog.EditLogSerializer;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class Catalog {

    private static final Logger LOG = LoggerFactory.getLogger(Catalog.class);

    private final ConcurrentHashMap<String, Database> databases = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Backend> backends = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ColocateGroup> colocateGroups = new ConcurrentHashMap<>();
    private final AtomicLong nextId = new AtomicLong(10000);
    private volatile EditLog editLog;

    public void setEditLog(EditLog editLog) {
        this.editLog = editLog;
    }

    public EditLog getEditLog() {
        return editLog;
    }

    public long nextId() {
        return nextId.incrementAndGet();
    }

    public long getNextIdValue() {
        return nextId.get();
    }

    // --- Database operations ---
    public void createDatabase(String name, boolean ifNotExists) throws MetaException {
        String key = name.toLowerCase();
        if (databases.containsKey(key)) {
            if (ifNotExists) return;
            throw new MetaException("Database already exists: " + name);
        }
        long dbId = nextId();
        databases.put(key, new Database(dbId, name));
        logEdit(EditLogOpType.OP_CREATE_DB, EditLogSerializer.serializeCreateDb(dbId, name));
    }

    public void dropDatabase(String name, boolean ifExists) throws MetaException {
        String key = name.toLowerCase();
        if (!databases.containsKey(key)) {
            if (ifExists) return;
            throw new MetaException("Database does not exist: " + name);
        }
        databases.remove(key);
        logEdit(EditLogOpType.OP_DROP_DB, EditLogSerializer.serializeDropDb(name));
    }

    public Database getDatabase(String name) throws MetaException {
        Database db = databases.get(name.toLowerCase());
        if (db == null) throw new MetaException("Database does not exist: " + name);
        return db;
    }

    public boolean hasDatabase(String name) {
        return databases.containsKey(name.toLowerCase());
    }

    public Collection<String> getDatabaseNames() {
        List<String> names = new ArrayList<>();
        for (Database db : databases.values()) {
            names.add(db.getName());
        }
        return names;
    }

    // --- Table operations ---
    public Table createTable(String dbName, ParsedStatement.CreateTable stmt) throws MetaException {
        Database db = getDatabase(dbName);
        String tableName = stmt.getTableName();

        if (db.hasTable(tableName)) {
            if (stmt.isIfNotExists()) return db.getTable(tableName);
            throw new MetaException("Table already exists: " + tableName);
        }

        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (ParsedStatement.ColumnDef col : stmt.getColumns()) {
            schemaBuilder.addColumn(new ColumnDefinition(
                    col.getName(), col.getDataType(), !col.isNotNull(),
                    col.getDefaultValue(), col.getMaxLength()));
        }
        TableSchema schema = schemaBuilder.build();

        KeysType keysType = stmt.getKeysType();
        List<String> keyColumns = stmt.getKeyColumns();

        List<String> distColumns = stmt.getDistributionColumns();
        int buckets = stmt.getBuckets();
        if (distColumns.isEmpty()) {
            if (!keyColumns.isEmpty()) {
                distColumns = keyColumns;
            } else {
                distColumns = new ArrayList<>();
                distColumns.add(schema.getColumn(0).getName());
            }
        }

        DistributionInfo distInfo = new DistributionInfo(distColumns, buckets);
        int schemaHash = schema.hashCode();

        Table table = new Table(nextId(), tableName, schema, keysType, keyColumns, distInfo, schemaHash);
        if (stmt.getPartitionColumn() != null) {
            table.setPartitionColumn(stmt.getPartitionColumn());
        }
        db.addTable(table);
        return table;
    }

    public void dropTable(String dbName, String tableName, boolean ifExists) throws MetaException {
        Database db = getDatabase(dbName);
        if (!db.hasTable(tableName)) {
            if (ifExists) return;
            throw new MetaException("Table does not exist: " + tableName);
        }
        db.removeTable(tableName);
        logEdit(EditLogOpType.OP_DROP_TABLE, EditLogSerializer.serializeDropTable(dbName, tableName));
    }

    public void replayCreateDatabase(long dbId, String dbName) {
        String key = dbName.toLowerCase();
        if (!databases.containsKey(key)) {
            databases.put(key, new Database(dbId, dbName));
            updateNextId(dbId);
        }
    }

    // --- Backend operations ---
    public Backend registerBackend(String host, int port) {
        for (Backend b : backends.values()) {
            if (b.getHost().equals(host) && b.getPort() == port) {
                b.setAlive(true);
                b.updateHeartbeat();
                return b;
            }
        }
        Backend backend = new Backend(nextId(), host, port);
        backends.put(backend.getId(), backend);
        logEdit(EditLogOpType.OP_ADD_BACKEND, EditLogSerializer.serializeAddBackend(backend));
        return backend;
    }

    public Backend getBackend(long backendId) {
        return backends.get(backendId);
    }

    public Collection<Backend> getAliveBackends() {
        List<Backend> alive = new ArrayList<>();
        for (Backend b : backends.values()) {
            if (b.isAlive()) alive.add(b);
        }
        return alive;
    }

    public Collection<Backend> getAllBackends() {
        return backends.values();
    }

    public void replayAddBackend(long backendId, String host, int port) {
        Backend backend = new Backend(backendId, host, port);
        backends.put(backendId, backend);
        updateNextId(backendId);
    }

    public void updateNextId(long usedId) {
        long current = nextId.get();
        while (usedId >= current) {
            if (nextId.compareAndSet(current, usedId + 1)) break;
            current = nextId.get();
        }
    }

    // --- Colocate group operations ---
    public ColocateGroup getColocateGroup(String groupName) {
        return colocateGroups.get(groupName.toLowerCase());
    }

    public ColocateGroup createColocateGroup(String groupName, List<DataType> columnTypes,
                                              int buckets) {
        String key = groupName.toLowerCase();
        ColocateGroup existing = colocateGroups.get(key);
        if (existing != null) return existing;
        ColocateGroup group = new ColocateGroup(nextId(), groupName, columnTypes, buckets);
        colocateGroups.put(key, group);
        return group;
    }

    public boolean isColocated(Table t1, Table t2) {
        String g1 = t1.getColocateGroup();
        String g2 = t2.getColocateGroup();
        if (g1 == null || g2 == null) return false;
        return g1.equalsIgnoreCase(g2);
    }

    public void alterTable(String dbName, ParsedStatement.AlterTable stmt) throws MetaException {
        Database db = getDatabase(dbName);
        Table table = db.getTable(stmt.getTableName());
        if (table == null) throw new MetaException("Table does not exist: " + stmt.getTableName());

        TableSchema oldSchema = table.getSchema();
        TableSchema.Builder builder = TableSchema.builder();

        if (stmt.getAlterType() == ParsedStatement.AlterTable.AlterType.ADD_COLUMN) {
            for (int i = 0; i < oldSchema.getColumnCount(); i++) {
                builder.addColumn(oldSchema.getColumn(i));
            }
            ParsedStatement.ColumnDef col = stmt.getNewColumn();
            builder.addColumn(new ColumnDefinition(
                    col.getName(), col.getDataType(), true,
                    col.getDefaultValue(), col.getMaxLength()));
        } else {
            String dropCol = stmt.getDropColumnName();
            if (table.getKeyColumns().contains(dropCol)) {
                throw new MetaException("Cannot drop key column: " + dropCol);
            }
            if (table.getDistributionInfo().getDistributionColumns().contains(dropCol)) {
                throw new MetaException("Cannot drop distribution column: " + dropCol);
            }
            boolean found = false;
            for (int i = 0; i < oldSchema.getColumnCount(); i++) {
                if (oldSchema.getColumn(i).getName().equalsIgnoreCase(dropCol)) {
                    found = true;
                    continue;
                }
                builder.addColumn(oldSchema.getColumn(i));
            }
            if (!found) throw new MetaException("Column not found: " + dropCol);
        }

        table.setSchema(builder.build());
    }

    public void logCreateTable(Database db, Table table) {
        logEdit(EditLogOpType.OP_CREATE_TABLE,
                EditLogSerializer.serializeCreateTable(db, table));
    }

    private void logEdit(EditLogOpType opType, byte[] data) {
        if (editLog == null) return;
        try {
            editLog.logEdit(opType, data);
        } catch (IOException e) {
            LOG.error("Failed to write edit log: op={}", opType, e);
        }
    }
}
