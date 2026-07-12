package io.github.xinfra.lab.adb.fe.editlog;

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
import io.github.xinfra.lab.adb.protocol.PEditAddBackend;
import io.github.xinfra.lab.adb.protocol.PEditCreateDatabase;
import io.github.xinfra.lab.adb.protocol.PEditCreateTable;
import io.github.xinfra.lab.adb.protocol.PEditDropDatabase;
import io.github.xinfra.lab.adb.protocol.PEditDropTable;
import io.github.xinfra.lab.adb.protocol.PEditPartition;
import io.github.xinfra.lab.adb.protocol.PEditPublishVersion;
import io.github.xinfra.lab.adb.protocol.PEditReplica;
import io.github.xinfra.lab.adb.protocol.PEditTablet;
import io.github.xinfra.lab.adb.protocol.PKeysType;
import io.github.xinfra.lab.adb.protocol.PTableSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class EditLogSerializer {

    private static final Logger LOG = LoggerFactory.getLogger(EditLogSerializer.class);

    public static byte[] serializeCreateDb(long dbId, String dbName) {
        return PEditCreateDatabase.newBuilder()
                .setDbId(dbId)
                .setDbName(dbName)
                .build().toByteArray();
    }

    public static byte[] serializeDropDb(String dbName) {
        return PEditDropDatabase.newBuilder()
                .setDbName(dbName)
                .build().toByteArray();
    }

    public static byte[] serializeCreateTable(Database db, Table table) {
        PEditCreateTable.Builder builder = PEditCreateTable.newBuilder()
                .setDbId(db.getDbId())
                .setDbName(db.getName())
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

        return builder.build().toByteArray();
    }

    public static byte[] serializeDropTable(String dbName, String tableName) {
        return PEditDropTable.newBuilder()
                .setDbName(dbName)
                .setTableName(tableName)
                .build().toByteArray();
    }

    public static byte[] serializeAddBackend(Backend backend) {
        return PEditAddBackend.newBuilder()
                .setBackendId(backend.getId())
                .setHost(backend.getHost())
                .setPort(backend.getPort())
                .build().toByteArray();
    }

    public static byte[] serializePublishVersion(long tabletId, long txnId,
                                                   long version, long replicaId) {
        return PEditPublishVersion.newBuilder()
                .setTabletId(tabletId)
                .setTxnId(txnId)
                .setVersion(version)
                .setReplicaId(replicaId)
                .build().toByteArray();
    }

    public static void replayEditLog(EditLogEntry entry, Catalog catalog) {
        try {
            switch (entry.getOpType()) {
                case OP_CREATE_DB:
                    replayCreateDb(entry.getData(), catalog);
                    break;
                case OP_DROP_DB:
                    replayDropDb(entry.getData(), catalog);
                    break;
                case OP_CREATE_TABLE:
                    replayCreateTable(entry.getData(), catalog);
                    break;
                case OP_DROP_TABLE:
                    replayDropTable(entry.getData(), catalog);
                    break;
                case OP_ADD_BACKEND:
                    replayAddBackend(entry.getData(), catalog);
                    break;
                case OP_TIMESTAMP:
                    break;
                default:
                    LOG.warn("Unknown edit log op: {}", entry.getOpType());
            }
        } catch (Exception e) {
            LOG.error("Failed to replay edit log entry logId={} op={}",
                    entry.getLogId(), entry.getOpType(), e);
        }
    }

    private static void replayCreateDb(byte[] data, Catalog catalog) throws Exception {
        PEditCreateDatabase pb = PEditCreateDatabase.parseFrom(data);
        catalog.replayCreateDatabase(pb.getDbId(), pb.getDbName());
    }

    private static void replayDropDb(byte[] data, Catalog catalog) throws Exception {
        PEditDropDatabase pb = PEditDropDatabase.parseFrom(data);
        catalog.dropDatabase(pb.getDbName(), true);
    }

    private static void replayCreateTable(byte[] data, Catalog catalog) throws Exception {
        PEditCreateTable pb = PEditCreateTable.parseFrom(data);

        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (PColumnDefinition col : pb.getSchema().getColumnsList()) {
            schemaBuilder.addColumn(new ColumnDefinition(
                    col.getName(), fromProtoDataType(col.getDataType()),
                    col.getNullable(), col.getDefaultValue(), col.getMaxLength()));
        }
        TableSchema schema = schemaBuilder.build();

        KeysType keysType = fromProtoKeysType(pb.getKeysType());
        List<String> keyColumns = new ArrayList<>(pb.getKeyColumnsList());
        List<String> distColumns = new ArrayList<>(pb.getDistributionColumnsList());
        DistributionInfo distInfo = new DistributionInfo(distColumns, pb.getBuckets());

        Table table = new Table(pb.getTableId(), pb.getTableName(), schema,
                keysType, keyColumns, distInfo, pb.getSchemaHash());

        for (PEditPartition pp : pb.getPartitionsList()) {
            Partition partition = new Partition(pp.getPartitionId(), pp.getPartitionName());
            partition.setVisibleVersion(pp.getVisibleVersion());
            for (PEditTablet pt : pp.getTabletsList()) {
                Tablet tablet = new Tablet(pt.getTabletId());
                for (PEditReplica pr : pt.getReplicasList()) {
                    Replica replica = new Replica(pr.getReplicaId(), pr.getBackendId());
                    replica.setVersion(pr.getVersion());
                    tablet.addReplica(replica);
                }
                partition.addTablet(tablet);
            }
            table.addPartition(partition);
        }

        Database db = catalog.getDatabase(pb.getDbName());
        db.addTable(table);
    }

    private static void replayDropTable(byte[] data, Catalog catalog) throws Exception {
        PEditDropTable pb = PEditDropTable.parseFrom(data);
        catalog.dropTable(pb.getDbName(), pb.getTableName(), true);
    }

    private static void replayAddBackend(byte[] data, Catalog catalog) throws Exception {
        PEditAddBackend pb = PEditAddBackend.parseFrom(data);
        catalog.replayAddBackend(pb.getBackendId(), pb.getHost(), pb.getPort());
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
