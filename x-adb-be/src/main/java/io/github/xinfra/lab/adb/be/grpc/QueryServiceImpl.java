package io.github.xinfra.lab.adb.be.grpc;

import io.github.xinfra.lab.adb.be.execution.pipeline.ExchangeBuffer;
import io.github.xinfra.lab.adb.be.execution.pipeline.PipelineBuilder;
import io.github.xinfra.lab.adb.be.execution.pipeline.PipelineExecutor;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.protocol.PColumnBatchData;
import io.github.xinfra.lab.adb.protocol.PFragmentRequest;
import io.github.xinfra.lab.adb.protocol.PFragmentResponse;
import io.github.xinfra.lab.adb.protocol.PCancelFragmentRequest;
import io.github.xinfra.lab.adb.protocol.PCancelFragmentResponse;
import io.github.xinfra.lab.adb.protocol.PStatus;
import io.github.xinfra.lab.adb.protocol.QueryServiceGrpc;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class QueryServiceImpl extends QueryServiceGrpc.QueryServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(QueryServiceImpl.class);

    private final TabletManager tabletManager;
    private final PipelineExecutor pipelineExecutor;
    private final ExchangeBuffer exchangeBuffer;

    public QueryServiceImpl(TabletManager tabletManager) {
        this(tabletManager, new PipelineExecutor(
                Math.max(2, Runtime.getRuntime().availableProcessors())), null);
    }

    public QueryServiceImpl(TabletManager tabletManager, PipelineExecutor pipelineExecutor) {
        this(tabletManager, pipelineExecutor, null);
    }

    public QueryServiceImpl(TabletManager tabletManager, PipelineExecutor pipelineExecutor,
                             ExchangeBuffer exchangeBuffer) {
        this.tabletManager = tabletManager;
        this.pipelineExecutor = pipelineExecutor;
        this.exchangeBuffer = exchangeBuffer;
    }

    @Override
    public void executeFragment(PFragmentRequest request, StreamObserver<PFragmentResponse> observer) {
        try {
            PipelineBuilder builder = new PipelineBuilder(tabletManager, exchangeBuffer);
            PipelineBuilder.BuildResult buildResult = builder.build(request);

            List<ColumnBatch> resultBatches = pipelineExecutor.executeFragment(
                    buildResult.getPipelines());

            PFragmentResponse.Builder response = PFragmentResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"));
            for (ColumnBatch batch : resultBatches) {
                byte[] serialized = ColumnBatchSerializer.serialize(batch);
                response.addBatches(PColumnBatchData.newBuilder()
                        .setData(ByteString.copyFrom(serialized)));
            }

            observer.onNext(response.build());
        } catch (Exception e) {
            LOG.error("ExecuteFragment failed", e);
            if (exchangeBuffer != null) {
                String queryId = request.getQueryId();
                if (queryId != null && !queryId.isEmpty()) {
                    exchangeBuffer.finishAllForQuery(queryId);
                }
            }
            observer.onNext(PFragmentResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(1).setMessage(e.getMessage()))
                    .build());
        }
        observer.onCompleted();
    }

    @Override
    public void cancelFragment(PCancelFragmentRequest request, StreamObserver<PCancelFragmentResponse> observer) {
        observer.onNext(PCancelFragmentResponse.newBuilder()
                .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                .build());
        observer.onCompleted();
    }

    public PipelineExecutor getPipelineExecutor() {
        return pipelineExecutor;
    }
}
