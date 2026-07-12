package io.github.xinfra.lab.adb.fe.catalog;

import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

public class Database {

    private final long dbId;
    private final String name;
    private final ConcurrentHashMap<String, Table> tables;

    public Database(long dbId, String name) {
        this.dbId = dbId;
        this.name = name;
        this.tables = new ConcurrentHashMap<>();
    }

    public long getDbId() { return dbId; }
    public String getName() { return name; }

    public Table getTable(String tableName) {
        return tables.get(tableName.toLowerCase());
    }

    public void addTable(Table table) {
        tables.put(table.getName().toLowerCase(), table);
    }

    public void removeTable(String tableName) {
        tables.remove(tableName.toLowerCase());
    }

    public boolean hasTable(String tableName) {
        return tables.containsKey(tableName.toLowerCase());
    }

    public Collection<Table> getTables() {
        return tables.values();
    }
}
