package io.github.xinfra.lab.adb.be.grpc;

import io.github.xinfra.lab.adb.be.storage.memtable.MemTable;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetDataWriter;
import io.github.xinfra.lab.adb.be.storage.parquet.ParquetWriteConfig;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletMeta;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.protocol.IngestionServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PIngestTabletRequest;
import io.github.xinfra.lab.adb.protocol.PIngestTabletResponse;
import io.github.xinfra.lab.adb.protocol.PPublishVersionRequest;
import io.github.xinfra.lab.adb.protocol.PPublishVersionResponse;
import io.github.xinfra.lab.adb.protocol.PStatus;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.Collections;
import java.util.UUID;

public class IngestionServiceImpl extends IngestionServiceGrpc.IngestionServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(IngestionServiceImpl.class);

    private final TabletManager tabletManager;

    public IngestionServiceImpl(TabletManager tabletManager) {
        this.tabletManager = tabletManager;
    }

    @Override
    public void ingestTablet(PIngestTabletRequest request, StreamObserver<PIngestTabletResponse> observer) {
        try {
            long tabletId = request.getTabletId();
            long txnId = request.getTxnId();

            byte[] data = request.getBatchData().getData().toByteArray();
            ColumnBatch batch = ColumnBatchSerializer.deserialize(data);

            TabletMeta meta = tabletManager.getTabletMeta(tabletId);

            String filePath = tabletManager.getDataDir() + File.separator
                    + tabletId + File.separator + txnId + "_" + UUID.randomUUID() + ".parquet";
            new File(filePath).getParentFile().mkdirs();

            ParquetWriteConfig writeConfig = ParquetWriteConfig.fromProperties(meta.getProperties());
            long rowsWritten = ParquetDataWriter.write(filePath, meta.getSchema(),
                    Collections.singletonList(batch), writeConfig);

            tabletManager.commitMemTable(tabletId, txnId, filePath, rowsWritten);

            observer.onNext(PIngestTabletResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                    .setRowsIngested(rowsWritten)
                    .build());
        } catch (Exception e) {
            LOG.error("IngestTablet failed", e);
            observer.onNext(PIngestTabletResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(1).setMessage(e.getMessage()))
                    .build());
        }
        observer.onCompleted();
    }

    @Override
    public void publishVersion(PPublishVersionRequest request, StreamObserver<PPublishVersionResponse> observer) {
        try {
            tabletManager.publishVersion(request.getTabletId(), request.getTxnId(), request.getVersion());
            observer.onNext(PPublishVersionResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                    .build());
        } catch (Exception e) {
            LOG.error("PublishVersion failed", e);
            observer.onNext(PPublishVersionResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(1).setMessage(e.getMessage()))
                    .build());
        }
        observer.onCompleted();
    }
}
