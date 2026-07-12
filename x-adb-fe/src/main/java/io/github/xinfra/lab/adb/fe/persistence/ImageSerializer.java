package io.github.xinfra.lab.adb.fe.persistence;

import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.DistributionInfo;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.protocol.PColumnDefinition;
import io.github.xinfra.lab.adb.protocol.PDataType;
import io.github.xinfra.lab.adb.protocol.PEditPartition;
import io.github.xinfra.lab.adb.protocol.PEditReplica;
import io.github.xinfra.lab.adb.protocol.PEditTablet;
import io.github.xinfra.lab.adb.protocol.PImageBackend;
import io.github.xinfra.lab.adb.protocol.PImageData;
import io.github.xinfra.lab.adb.protocol.PImageDatabase;
import io.github.xinfra.lab.adb.protocol.PImageTable;
import io.github.xinfra.lab.adb.protocol.PKeysType;
import io.github.xinfra.lab.adb.protocol.PTableSchema;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

public class ImageSerializer {

    public static byte[] serialize(Catalog catalog, long logId) {
        PImageData.Builder builder = PImageData.newBuilder()
                .setLogId(logId)
                .setNextId(catalog.getNextIdValue());

        for (String dbName : catalog.getDatabaseNames()) {
            try {
                Database db = catalog.getDatabase(dbName);
                PImageDatabase.Builder dbBuilder = PImageDatabase.newBuilder()
                        .setDbId(db.getDbId())
                        .setDbName(db.getName());

                for (Table table : db.getTables()) {
                    dbBuilder.addTables(serializeTable(table));
                }
                builder.addDatabases(dbBuilder);
            } catch (Exception e) {
                // skip
            }
        }

        for (Backend backend : catalog.getAllBackends()) {
            builder.addBackends(PImageBackend.newBuilder()
                    .setBackendId(backend.getId())
                    .setHost(backend.getHost())
                    .setPort(backend.getPort())
                    .setAlive(backend.isAlive()));
        }

        return builder.build().toByteArray();
    }

    public static void deserialize(byte[] data, Catalog catalog) throws Exception {
        PImageData image = PImageData.parseFrom(data);

        for (PImageBackend pb : image.getBackendsList()) {
            catalog.replayAddBackend(pb.getBackendId(), pb.getHost(), pb.getPort());
        }

        for (PImageDatabase pdb : image.getDatabasesList()) {
            catalog.replayCreateDatabase(pdb.getDbId(), pdb.getDbName());
            Database db = catalog.getDatabase(pdb.getDbName());

            for (PImageTable pt : pdb.getTablesList()) {
                Table table = deserializeTable(pt);
                db.addTable(table);
                catalog.updateNextId(pt.getTableId());
                updateNextIdFromTable(catalog, pt);
            }
        }

        if (image.getNextId() > 0) {
            catalog.updateNextId(image.getNextId() - 1);
        }
    }

    public static long getLogId(byte[] data) throws Exception {
        PImageData image = PImageData.parseFrom(data);
        return image.getLogId();
    }

    private static PImageTable serializeTable(Table table) {
        PImageTable.Builder builder = PImageTable.newBuilder()
                .setTableId(table.getTableId())
                .setTableName(table.getName())
                .setSchema(toProtoSchema(table.getSchema()))
                .setKeysType(toProtoKeysType(table.getKeysType()))
                .addAllKeyColumns(table.getKeyColumns())
                .addAllDistributionColumns(table.getDistributionInfo().getDistributionColumns())
                .setBuckets(table.getDistributionInfo().getBuckets())
                .setSchemaHash(table.getSchemaHash());

        for (Partition partition : table.getPartitions()) {
            PEditPartition.Builder pb = PEditPartition.newBuilder()
                    .setPartitionId(partition.getPartitionId())
                    .setPartitionName(partition.getName())
                    .setVisibleVersion(partition.getVisibleVersion());

            for (Tablet tablet : partition.getTablets()) {
                PEditTablet.Builder tb = PEditTablet.newBuilder()
                        .setTabletId(tablet.getTabletId());
                for (Replica replica : tablet.getReplicas()) {
                    tb.addReplicas(PEditReplica.newBuilder()
                            .setReplicaId(replica.getReplicaId())
                            .setBackendId(replica.getBackendId())
                            .setVersion(replica.getVersion()));
                }
                pb.addTablets(tb);
            }
            builder.addPartitions(pb);
        }
        return builder.build();
    }

    private static Table deserializeTable(PImageTable pt) {
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (PColumnDefinition col : pt.getSchema().getColumnsList()) {
            schemaBuilder.addColumn(new ColumnDefinition(
                    col.getName(), fromProtoDataType(col.getDataType()),
                    col.getNullable(), col.getDefaultValue(), col.getMaxLength()));
        }
        TableSchema schema = schemaBuilder.build();

        KeysType keysType = fromProtoKeysType(pt.getKeysType());
        List<String> keyColumns = new ArrayList<>(pt.getKeyColumnsList());
        List<String> distColumns = new ArrayList<>(pt.getDistributionColumnsList());
        DistributionInfo distInfo = new DistributionInfo(distColumns, pt.getBuckets());

        Table table = new Table(pt.getTableId(), pt.getTableName(), schema,
                keysType, keyColumns, distInfo, pt.getSchemaHash());

        for (PEditPartition pp : pt.getPartitionsList()) {
            Partition partition = new Partition(pp.getPartitionId(), pp.getPartitionName());
            partition.setVisibleVersion(pp.getVisibleVersion());
            for (PEditTablet ptab : pp.getTabletsList()) {
                Tablet tablet = new Tablet(ptab.getTabletId());
                for (PEditReplica pr : ptab.getReplicasList()) {
                    Replica replica = new Replica(pr.getReplicaId(), pr.getBackendId());
                    replica.setVersion(pr.getVersion());
                    tablet.addReplica(replica);
                }
                partition.addTablet(tablet);
            }
            table.addPartition(partition);
        }
        return table;
    }

    private static void updateNextIdFromTable(Catalog catalog, PImageTable pt) {
        for (PEditPartition pp : pt.getPartitionsList()) {
            catalog.updateNextId(pp.getPartitionId());
            for (PEditTablet ptab : pp.getTabletsList()) {
                catalog.updateNextId(ptab.getTabletId());
                for (PEditReplica pr : ptab.getReplicasList()) {
                    catalog.updateNextId(pr.getReplicaId());
                }
            }
        }
    }

    private static PTableSchema toProtoSchema(TableSchema schema) {
        PTableSchema.Builder builder = PTableSchema.newBuilder();
        for (int i = 0; i < schema.getColumnCount(); i++) {
            ColumnDefinition col = schema.getColumn(i);
            builder.addColumns(PColumnDefinition.newBuilder()
                    .setName(col.getName())
                    .setDataType(toProtoDataType(col.getDataType()))
                    .setNullable(col.isNullable())
                    .setMaxLength(col.getMaxLength()));
        }
        return builder.build();
    }

    private static PDataType toProtoDataType(DataType dt) {
        switch (dt) {
            case BOOLEAN: return PDataType.P_BOOLEAN;
            case INT: return PDataType.P_INT;
            case BIGINT: return PDataType.P_BIGINT;
            case FLOAT: return PDataType.P_FLOAT;
            case DOUBLE: return PDataType.P_DOUBLE;
            case VARCHAR: return PDataType.P_VARCHAR;
            case DATE: return PDataType.P_DATE;
            case TIMESTAMP: return PDataType.P_TIMESTAMP;
            case DECIMAL: return PDataType.P_DECIMAL;
            default: throw new IllegalArgumentException("Unknown type: " + dt);
        }
    }

    private static DataType fromProtoDataType(PDataType dt) {
        switch (dt) {
            case P_BOOLEAN: return DataType.BOOLEAN;
            case P_INT: return DataType.INT;
            case P_BIGINT: return DataType.BIGINT;
            case P_FLOAT: return DataType.FLOAT;
            case P_DOUBLE: return DataType.DOUBLE;
            case P_VARCHAR: return DataType.VARCHAR;
            case P_DATE: return DataType.DATE;
            case P_TIMESTAMP: return DataType.TIMESTAMP;
            case P_DECIMAL: return DataType.DECIMAL;
            default: throw new IllegalArgumentException("Unknown proto type: " + dt);
        }
    }

    private static PKeysType toProtoKeysType(KeysType kt) {
        switch (kt) {
            case DUPLICATE_KEYS: return PKeysType.P_DUPLICATE_KEYS;
            case UNIQUE_KEYS: return PKeysType.P_UNIQUE_KEYS;
            case AGGREGATE_KEYS: return PKeysType.P_AGGREGATE_KEYS;
            default: throw new IllegalArgumentException("Unknown keys type: " + kt);
        }
    }

    private static KeysType fromProtoKeysType(PKeysType kt) {
        switch (kt) {
            case P_DUPLICATE_KEYS: return KeysType.DUPLICATE_KEYS;
            case P_UNIQUE_KEYS: return KeysType.UNIQUE_KEYS;
            case P_AGGREGATE_KEYS: return KeysType.AGGREGATE_KEYS;
            default: throw new IllegalArgumentException("Unknown proto keys type: " + kt);
        }
    }
}
