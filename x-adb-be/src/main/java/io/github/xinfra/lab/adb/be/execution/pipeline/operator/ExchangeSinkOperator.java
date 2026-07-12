package io.github.xinfra.lab.adb.be.execution.pipeline.operator;

import io.github.xinfra.lab.adb.be.execution.pipeline.SinkOperator;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.protocol.ExchangeServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PColumnBatchData;
import io.github.xinfra.lab.adb.protocol.PTransmitDataRequest;
import io.github.xinfra.lab.adb.protocol.PTransmitDataResponse;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class ExchangeSinkOperator implements SinkOperator {

    private static final Logger LOG = LoggerFactory.getLogger(ExchangeSinkOperator.class);

    public enum ExchangeType {
        GATHER, BROADCAST, SHUFFLE
    }

    private final String queryId;
    private final int fragmentId;
    private final int senderId;
    private final List<ExchangeTarget> targets;
    private final ExchangeType exchangeType;
    private final String partitionColumn;
    private final TableSchema schema;
    private final Map<String, ChannelAndStub> stubs = new HashMap<>();

    public ExchangeSinkOperator(String queryId, int fragmentId, int senderId,
                                List<ExchangeTarget> targets, ExchangeType exchangeType,
                                String partitionColumn, TableSchema schema) {
        this.queryId = queryId;
        this.fragmentId = fragmentId;
        this.senderId = senderId;
        this.targets = targets;
        this.exchangeType = exchangeType;
        this.partitionColumn = partitionColumn;
        this.schema = schema;
    }

    @Override
    public void consume(ColumnBatch batch) {
        switch (exchangeType) {
            case GATHER:
                sendToTarget(targets.get(0), batch);
                break;
            case BROADCAST:
                for (ExchangeTarget target : targets) {
                    sendToTarget(target, batch);
                }
                break;
            case SHUFFLE:
                shuffleSend(batch);
                break;
        }
    }

    @Override
    public void finishSink() {
        for (ExchangeTarget target : targets) {
            sendEos(target);
        }
    }

    @Override
    public void close() {
        for (ChannelAndStub cs : stubs.values()) {
            try {
                cs.channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                cs.channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        stubs.clear();
    }

    private void sendToTarget(ExchangeTarget target, ColumnBatch batch) {
        byte[] serialized = ColumnBatchSerializer.serialize(batch);
        ExchangeServiceGrpc.ExchangeServiceBlockingStub stub = getStub(target);

        PTransmitDataResponse response = stub.transmitData(
                PTransmitDataRequest.newBuilder()
                        .setQueryId(queryId)
                        .setFragmentId(target.getDestFragmentId())
                        .setSenderId(senderId)
                        .setBatchData(PColumnBatchData.newBuilder()
                                .setData(ByteString.copyFrom(serialized)))
                        .build());

        if (response.getStatus().getCode() != 0) {
            throw new RuntimeException("TransmitData failed: " + response.getStatus().getMessage());
        }
    }

    private void sendEos(ExchangeTarget target) {
        ExchangeServiceGrpc.ExchangeServiceBlockingStub stub = getStub(target);

        stub.transmitData(PTransmitDataRequest.newBuilder()
                .setQueryId(queryId)
                .setFragmentId(target.getDestFragmentId())
                .setSenderId(senderId)
                .setEos(true)
                .build());
    }

    private void shuffleSend(ColumnBatch batch) {
        if (partitionColumn == null || targets.size() <= 1) {
            sendToTarget(targets.get(0), batch);
            return;
        }

        int partColIdx = schema.getColumnIndex(partitionColumn);
        int numTargets = targets.size();

        @SuppressWarnings("unchecked")
        List<Integer>[] partitionRows = new List[numTargets];
        for (int i = 0; i < numTargets; i++) {
            partitionRows[i] = new ArrayList<>();
        }

        for (int r = 0; r < batch.getRowCount(); r++) {
            ColumnVector vec = batch.getColumn(partColIdx);
            int hash = vec.isNull(r) ? 0 : extractValue(vec, r).hashCode();
            int targetIdx = Math.abs(hash) % numTargets;
            partitionRows[targetIdx].add(r);
        }

        for (int t = 0; t < numTargets; t++) {
            List<Integer> rows = partitionRows[t];
            if (rows.isEmpty()) continue;

            ColumnVector[] cols = new ColumnVector[schema.getColumnCount()];
            for (int c = 0; c < schema.getColumnCount(); c++) {
                DataType dt = schema.getColumn(c).getDataType();
                cols[c] = VectorFactory.create(dt, rows.size());
                ColumnVector srcVec = batch.getColumn(c);
                for (int r : rows) {
                    appendValue(cols[c], srcVec, r, dt);
                }
            }

            ColumnBatch partBatch = new ColumnBatch(schema, cols, rows.size());
            sendToTarget(targets.get(t), partBatch);
        }
    }

    private Object extractValue(ColumnVector vec, int row) {
        switch (vec.getDataType()) {
            case BOOLEAN: return vec.getBoolean(row);
            case INT: case DATE: return vec.getInt(row);
            case BIGINT: case TIMESTAMP: return vec.getLong(row);
            case FLOAT: return vec.getFloat(row);
            case DOUBLE: return vec.getDouble(row);
            case VARCHAR: return vec.getString(row);
            default: return vec.getString(row);
        }
    }

    private void appendValue(ColumnVector dest, ColumnVector src, int row, DataType dt) {
        if (src.isNull(row)) { dest.appendNull(); return; }
        switch (dt) {
            case BOOLEAN: dest.appendBoolean(src.getBoolean(row)); break;
            case INT: case DATE: dest.appendInt(src.getInt(row)); break;
            case BIGINT: case TIMESTAMP: dest.appendLong(src.getLong(row)); break;
            case FLOAT: dest.appendFloat(src.getFloat(row)); break;
            case DOUBLE: dest.appendDouble(src.getDouble(row)); break;
            case VARCHAR: dest.appendString(src.getString(row)); break;
            default: dest.appendString(src.getString(row)); break;
        }
    }

    private ExchangeServiceGrpc.ExchangeServiceBlockingStub getStub(ExchangeTarget target) {
        String key = target.getHost() + ":" + target.getPort();
        ChannelAndStub cs = stubs.computeIfAbsent(key, k -> {
            ManagedChannel ch = ManagedChannelBuilder
                    .forAddress(target.getHost(), target.getPort())
                    .usePlaintext()
                    .build();
            return new ChannelAndStub(ch, ExchangeServiceGrpc.newBlockingStub(ch));
        });
        return cs.stub;
    }

    public static class ExchangeTarget {
        private final String host;
        private final int port;
        private final int destFragmentId;

        public ExchangeTarget(String host, int port, int destFragmentId) {
            this.host = host;
            this.port = port;
            this.destFragmentId = destFragmentId;
        }

        public String getHost() { return host; }
        public int getPort() { return port; }
        public int getDestFragmentId() { return destFragmentId; }
    }

    private static class ChannelAndStub {
        final ManagedChannel channel;
        final ExchangeServiceGrpc.ExchangeServiceBlockingStub stub;

        ChannelAndStub(ManagedChannel channel,
                       ExchangeServiceGrpc.ExchangeServiceBlockingStub stub) {
            this.channel = channel;
            this.stub = stub;
        }
    }
}
