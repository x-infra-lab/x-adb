package io.github.xinfra.lab.adb.be.grpc;

import io.github.xinfra.lab.adb.be.execution.pipeline.ExchangeBuffer;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.protocol.ExchangeServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PStatus;
import io.github.xinfra.lab.adb.protocol.PTransmitDataRequest;
import io.github.xinfra.lab.adb.protocol.PTransmitDataResponse;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ExchangeServiceImpl extends ExchangeServiceGrpc.ExchangeServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(ExchangeServiceImpl.class);

    private final ExchangeBuffer exchangeBuffer;

    public ExchangeServiceImpl(ExchangeBuffer exchangeBuffer) {
        this.exchangeBuffer = exchangeBuffer;
    }

    @Override
    public void transmitData(PTransmitDataRequest request,
                             StreamObserver<PTransmitDataResponse> observer) {
        try {
            String queryId = request.getQueryId();
            int fragmentId = request.getFragmentId();
            int senderId = request.getSenderId();

            if (request.getEos()) {
                exchangeBuffer.signalEos(queryId, fragmentId, senderId);
            } else if (request.hasBatchData()
                    && !request.getBatchData().getData().isEmpty()) {
                ColumnBatch batch = ColumnBatchSerializer.deserialize(
                        request.getBatchData().getData().toByteArray());
                exchangeBuffer.addBatch(queryId, fragmentId, senderId, batch);
            }

            observer.onNext(PTransmitDataResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                    .build());
        } catch (Exception e) {
            LOG.error("TransmitData failed", e);
            observer.onNext(PTransmitDataResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(1).setMessage(e.getMessage()))
                    .build());
        }
        observer.onCompleted();
    }
}
