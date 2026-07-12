package io.github.xinfra.lab.adb.be.storage.tablet;

import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;

import java.util.Collections;
import java.util.List;
import java.util.Map;

public class TabletMeta {

    private final long tabletId;
    private volatile TableSchema schema;
    private final KeysType keysType;
    private final int schemaHash;
    private final Map<String, String> properties;
    private final List<String> keyColumns;

    public TabletMeta(long tabletId, TableSchema schema, KeysType keysType, int schemaHash) {
        this(tabletId, schema, keysType, schemaHash, Collections.emptyMap(), Collections.emptyList());
    }

    public TabletMeta(long tabletId, TableSchema schema, KeysType keysType, int schemaHash,
                       Map<String, String> properties) {
        this(tabletId, schema, keysType, schemaHash, properties, Collections.emptyList());
    }

    public TabletMeta(long tabletId, TableSchema schema, KeysType keysType, int schemaHash,
                       Map<String, String> properties, List<String> keyColumns) {
        this.tabletId = tabletId;
        this.schema = schema;
        this.keysType = keysType;
        this.schemaHash = schemaHash;
        this.properties = properties != null ? properties : Collections.emptyMap();
        this.keyColumns = keyColumns != null ? keyColumns : Collections.emptyList();
    }

    public long getTabletId() { return tabletId; }
    public TableSchema getSchema() { return schema; }
    public void setSchema(TableSchema schema) { this.schema = schema; }
    public KeysType getKeysType() { return keysType; }
    public int getSchemaHash() { return schemaHash; }
    public Map<String, String> getProperties() { return properties; }
    public List<String> getKeyColumns() { return keyColumns; }
}
