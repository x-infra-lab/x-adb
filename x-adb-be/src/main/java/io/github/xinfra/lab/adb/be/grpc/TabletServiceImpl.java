package io.github.xinfra.lab.adb.be.grpc;

import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataReader;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataWriter;
import io.github.xinfra.lab.adb.be.storage.tablet.Rowset;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletMeta;
import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.protocol.PColumnDefinition;
import io.github.xinfra.lab.adb.protocol.PCreateTabletRequest;
import io.github.xinfra.lab.adb.protocol.PCreateTabletResponse;
import io.github.xinfra.lab.adb.protocol.PDropTabletRequest;
import io.github.xinfra.lab.adb.protocol.PDropTabletResponse;
import io.github.xinfra.lab.adb.protocol.PCloneTabletRequest;
import io.github.xinfra.lab.adb.protocol.PCloneTabletResponse;
import io.github.xinfra.lab.adb.protocol.PAlterTabletRequest;
import io.github.xinfra.lab.adb.protocol.PAlterTabletResponse;
import io.github.xinfra.lab.adb.protocol.PTruncateTabletRequest;
import io.github.xinfra.lab.adb.protocol.PTruncateTabletResponse;
import io.github.xinfra.lab.adb.protocol.PSnapshotRequest;
import io.github.xinfra.lab.adb.protocol.PSnapshotResponse;
import io.github.xinfra.lab.adb.protocol.PStatus;
import io.github.xinfra.lab.adb.protocol.TabletServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

public class TabletServiceImpl extends TabletServiceGrpc.TabletServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(TabletServiceImpl.class);

    private final TabletManager tabletManager;

    public TabletServiceImpl(TabletManager tabletManager) {
        this.tabletManager = tabletManager;
    }

    @Override
    public void createTablet(PCreateTabletRequest request, StreamObserver<PCreateTabletResponse> observer) {
        try {
            TableSchema schema = fromProtoSchema(request.getSchema());
            KeysType keysType = fromProtoKeysType(request.getKeysType());
            java.util.Map<String, String> properties = request.getPropertiesMap();
            java.util.List<String> keyColumns = request.getKeyColumnsList();
            tabletManager.createTablet(request.getTabletId(), schema, keysType, request.getSchemaHash(),
                    properties, keyColumns);
            observer.onNext(PCreateTabletResponse.newBuilder()
                    .setStatus(ok()).build());
        } catch (Exception e) {
            LOG.error("CreateTablet failed", e);
            observer.onNext(PCreateTabletResponse.newBuilder()
                    .setStatus(err(e)).build());
        }
        observer.onCompleted();
    }

    @Override
    public void dropTablet(PDropTabletRequest request, StreamObserver<PDropTabletResponse> observer) {
        try {
            tabletManager.dropTablet(request.getTabletId());
            observer.onNext(PDropTabletResponse.newBuilder()
                    .setStatus(ok()).build());
        } catch (Exception e) {
            LOG.error("DropTablet failed", e);
            observer.onNext(PDropTabletResponse.newBuilder()
                    .setStatus(err(e)).build());
        }
        observer.onCompleted();
    }

    @Override
    public void cloneTablet(PCloneTabletRequest request, StreamObserver<PCloneTabletResponse> observer) {
        try {
            long tabletId = request.getTabletId();
            String sourceHost = request.getSourceHost();
            int sourcePort = request.getSourcePort();

            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(sourceHost, sourcePort)
                    .usePlaintext()
                    .build();

            try {
                TabletServiceGrpc.TabletServiceBlockingStub stub =
                        TabletServiceGrpc.newBlockingStub(channel);

                PSnapshotResponse snapResp = stub.snapshot(PSnapshotRequest.newBuilder()
                        .setTabletId(tabletId)
                        .setVersion(-1)
                        .build());

                if (snapResp.getStatus().getCode() != 0) {
                    throw new RuntimeException("Snapshot failed: " + snapResp.getStatus().getMessage());
                }

                String snapshotPath = snapResp.getSnapshotPath();
                if (snapshotPath != null && !snapshotPath.isEmpty()) {
                    TabletMeta meta = tabletManager.getTabletMeta(tabletId);

                    String[] paths = snapshotPath.split(",");
                    for (String path : paths) {
                        String trimmed = path.trim();
                        if (trimmed.isEmpty()) continue;

                        List<ColumnBatch> batches = ParquetDataReader.read(
                                trimmed, meta.getSchema(), null, null, -1);

                        if (!batches.isEmpty()) {
                            String destPath = tabletManager.getDataDir() + File.separator +
                                    "clone_" + tabletId + "_" + System.currentTimeMillis() + ".parquet";
                            long rows = ParquetDataWriter.write(destPath, meta.getSchema(), batches);

                            long rowsetId = tabletManager.nextRowsetId();
                            Rowset rowset = new Rowset(rowsetId, -1, destPath, rows);
                            rowset.setState(Rowset.State.VISIBLE);
                            rowset.setVersion(1);

                            List<Rowset> emptyList = new ArrayList<>();
                            tabletManager.replaceRowsets(tabletId, emptyList, rowset);
                        }
                    }
                }

                LOG.info("Clone completed for tablet {} from {}:{}",
                        tabletId, sourceHost, sourcePort);
                observer.onNext(PCloneTabletResponse.newBuilder()
                        .setStatus(ok()).build());
            } finally {
                channel.shutdown();
            }
        } catch (Exception e) {
            LOG.error("CloneTablet failed", e);
            observer.onNext(PCloneTabletResponse.newBuilder()
                    .setStatus(err(e)).build());
        }
        observer.onCompleted();
    }

    @Override
    public void snapshot(PSnapshotRequest request, StreamObserver<PSnapshotResponse> observer) {
        try {
            long tabletId = request.getTabletId();
            long version = request.getVersion();

            List<Rowset> visible;
            if (version <= 0) {
                visible = tabletManager.getAllRowsets(tabletId);
                List<Rowset> filtered = new ArrayList<>();
                for (Rowset rs : visible) {
                    if (rs.getState() == Rowset.State.VISIBLE) {
                        filtered.add(rs);
                    }
                }
                visible = filtered;
            } else {
                visible = tabletManager.getVisibleRowsets(tabletId, version);
            }

            StringBuilder paths = new StringBuilder();
            for (Rowset rs : visible) {
                if (paths.length() > 0) paths.append(",");
                paths.append(rs.getFilePath());
            }

            observer.onNext(PSnapshotResponse.newBuilder()
                    .setStatus(ok())
                    .setSnapshotPath(paths.toString())
                    .build());
        } catch (Exception e) {
            LOG.error("Snapshot failed", e);
            observer.onNext(PSnapshotResponse.newBuilder()
                    .setStatus(err(e)).build());
        }
        observer.onCompleted();
    }

    @Override
    public void truncateTablet(PTruncateTabletRequest request, StreamObserver<PTruncateTabletResponse> observer) {
        try {
            tabletManager.truncateTablet(request.getTabletId());
            observer.onNext(PTruncateTabletResponse.newBuilder()
                    .setStatus(ok()).build());
        } catch (Exception e) {
            LOG.error("TruncateTablet failed", e);
            observer.onNext(PTruncateTabletResponse.newBuilder()
                    .setStatus(err(e)).build());
        }
        observer.onCompleted();
    }

    @Override
    public void alterTablet(PAlterTabletRequest request, StreamObserver<PAlterTabletResponse> observer) {
        try {
            TableSchema newSchema = fromProtoSchema(request.getNewSchema());
            tabletManager.alterTabletSchema(request.getTabletId(), newSchema);
            observer.onNext(PAlterTabletResponse.newBuilder()
                    .setStatus(ok()).build());
        } catch (Exception e) {
            LOG.error("AlterTablet failed", e);
            observer.onNext(PAlterTabletResponse.newBuilder()
                    .setStatus(err(e)).build());
        }
        observer.onCompleted();
    }

    private TableSchema fromProtoSchema(io.github.xinfra.lab.adb.protocol.PTableSchema pSchema) {
        TableSchema.Builder builder = TableSchema.builder();
        for (PColumnDefinition pCol : pSchema.getColumnsList()) {
            DataType dt = fromProtoDataType(pCol.getDataType());
            builder.addColumn(new ColumnDefinition(pCol.getName(), dt, pCol.getNullable(), null, pCol.getMaxLength()));
        }
        return builder.build();
    }

    static DataType fromProtoDataType(io.github.xinfra.lab.adb.protocol.PDataType pdt) {
        switch (pdt) {
            case P_BOOLEAN: return DataType.BOOLEAN;
            case P_INT: return DataType.INT;
            case P_BIGINT: return DataType.BIGINT;
            case P_FLOAT: return DataType.FLOAT;
            case P_DOUBLE: return DataType.DOUBLE;
            case P_VARCHAR: return DataType.VARCHAR;
            case P_DATE: return DataType.DATE;
            case P_TIMESTAMP: return DataType.TIMESTAMP;
            case P_DECIMAL: return DataType.DECIMAL;
            default: return DataType.VARCHAR;
        }
    }

    static KeysType fromProtoKeysType(io.github.xinfra.lab.adb.protocol.PKeysType pkt) {
        switch (pkt) {
            case P_UNIQUE_KEYS: return KeysType.UNIQUE_KEYS;
            case P_AGGREGATE_KEYS: return KeysType.AGGREGATE_KEYS;
            default: return KeysType.DUPLICATE_KEYS;
        }
    }

    private static PStatus ok() {
        return PStatus.newBuilder().setCode(0).setMessage("OK").build();
    }

    private static PStatus err(Exception e) {
        return PStatus.newBuilder().setCode(1).setMessage(e.getMessage()).build();
    }
}
