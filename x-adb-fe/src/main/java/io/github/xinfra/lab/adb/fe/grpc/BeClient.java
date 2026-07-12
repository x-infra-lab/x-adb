package io.github.xinfra.lab.adb.fe.grpc;

import io.github.xinfra.lab.adb.common.schema.ColumnDefinition;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.expr.Expr;
import io.github.xinfra.lab.adb.common.expr.ExprSerializer;
import io.github.xinfra.lab.adb.fe.parser.ParsedStatement;
import io.github.xinfra.lab.adb.protocol.IngestionServiceGrpc;
import io.github.xinfra.lab.adb.protocol.MutationServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PAssignment;
import io.github.xinfra.lab.adb.protocol.PColumnBatchData;
import io.github.xinfra.lab.adb.protocol.PColumnDefinition;
import io.github.xinfra.lab.adb.protocol.PCreateTabletRequest;
import io.github.xinfra.lab.adb.protocol.PCreateTabletResponse;
import io.github.xinfra.lab.adb.protocol.PDataType;
import io.github.xinfra.lab.adb.protocol.PDropTabletRequest;
import io.github.xinfra.lab.adb.protocol.PDropTabletResponse;
import io.github.xinfra.lab.adb.protocol.PAggFunction;
import io.github.xinfra.lab.adb.protocol.PAggregateInfo;
import io.github.xinfra.lab.adb.protocol.PBroadcastJoinInfo;
import io.github.xinfra.lab.adb.protocol.PCloneTabletRequest;
import io.github.xinfra.lab.adb.protocol.PCloneTabletResponse;
import io.github.xinfra.lab.adb.protocol.PExchangeTarget;
import io.github.xinfra.lab.adb.protocol.PFragmentRequest;
import io.github.xinfra.lab.adb.protocol.PFragmentResponse;
import io.github.xinfra.lab.adb.protocol.PTabletScanRange;
import io.github.xinfra.lab.adb.protocol.PIngestTabletRequest;
import io.github.xinfra.lab.adb.protocol.PIngestTabletResponse;
import io.github.xinfra.lab.adb.protocol.PKeysType;
import io.github.xinfra.lab.adb.protocol.PMutateTabletRequest;
import io.github.xinfra.lab.adb.protocol.PMutateTabletResponse;
import io.github.xinfra.lab.adb.protocol.PMutationType;
import io.github.xinfra.lab.adb.protocol.PPublishVersionRequest;
import io.github.xinfra.lab.adb.protocol.PPublishVersionResponse;
import io.github.xinfra.lab.adb.protocol.PTableSchema;
import io.github.xinfra.lab.adb.protocol.QueryServiceGrpc;
import io.github.xinfra.lab.adb.protocol.TabletServiceGrpc;
import io.github.xinfra.lab.adb.common.schema.KeysType;
import io.github.xinfra.lab.adb.common.type.DataType;
import com.google.protobuf.ByteString;
import io.github.xinfra.lab.adb.common.exception.RpcException;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class BeClient {

    private static final Logger LOG = LoggerFactory.getLogger(BeClient.class);

    private static final int DEFAULT_TIMEOUT_MS = 10_000;
    private static final int QUERY_TIMEOUT_MS = 60_000;
    private static final int CLONE_TIMEOUT_MS = 60_000;
    private static final int MAX_RETRIES = 3;
    private static final int MAX_INBOUND_MSG_SIZE = 64 * 1024 * 1024;

    private final ConcurrentHashMap<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    private ManagedChannel getChannel(String host, int port) {
        String key = host + ":" + port;
        return channels.computeIfAbsent(key, k ->
                ManagedChannelBuilder.forAddress(host, port)
                        .usePlaintext()
                        .keepAliveTime(5, TimeUnit.MINUTES)
                        .keepAliveTimeout(20, TimeUnit.SECONDS)
                        .maxInboundMessageSize(MAX_INBOUND_MSG_SIZE)
                        .build());
    }

    private <T> T retryCall(String host, int port, String opName, Callable<T> call) {
        return retryCall(host, port, opName, call, MAX_RETRIES);
    }

    private <T> T retryCall(String host, int port, String opName, Callable<T> call, int maxRetries) {
        Exception lastException = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                return call.call();
            } catch (StatusRuntimeException e) {
                lastException = e;
                Status.Code code = e.getStatus().getCode();
                if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                    if (attempt < maxRetries) {
                        long backoffMs = 100L * (1L << attempt);
                        LOG.warn("{} on {}:{} failed (attempt {}/{}), retrying in {}ms: {}",
                                opName, host, port, attempt + 1, maxRetries + 1, backoffMs, e.getMessage());
                        try { Thread.sleep(backoffMs); } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw wrapRpcException(host, port, opName, e);
                        }
                        continue;
                    }
                }
                throw wrapRpcException(host, port, opName, e);
            } catch (Exception e) {
                throw new RpcException(host, port, opName, false, e.getMessage(), e);
            }
        }
        throw wrapRpcException(host, port, opName, lastException);
    }

    private RpcException wrapRpcException(String host, int port, String opName, Exception e) {
        if (e instanceof StatusRuntimeException) {
            Status.Code code = ((StatusRuntimeException) e).getStatus().getCode();
            if (code == Status.Code.DEADLINE_EXCEEDED) {
                return new RpcException.RpcTimeoutException(host, port, opName, e);
            }
            if (code == Status.Code.UNAVAILABLE) {
                return new RpcException.RpcUnavailableException(host, port, opName, e);
            }
        }
        return new RpcException(host, port, opName, false, e.getMessage(), e);
    }

    public void createTablet(String host, int port, long tabletId,
                             TableSchema schema, KeysType keysType, int schemaHash) {
        createTablet(host, port, tabletId, schema, keysType, schemaHash, null);
    }

    public void createTablet(String host, int port, long tabletId,
                             TableSchema schema, KeysType keysType, int schemaHash,
                             java.util.Map<String, String> properties) {
        createTablet(host, port, tabletId, schema, keysType, schemaHash, properties, null);
    }

    public void createTablet(String host, int port, long tabletId,
                             TableSchema schema, KeysType keysType, int schemaHash,
                             java.util.Map<String, String> properties, java.util.List<String> keyColumns) {
        retryCall(host, port, "CreateTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            TabletServiceGrpc.TabletServiceBlockingStub stub = TabletServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            PTableSchema pSchema = toProtoSchema(schema);
            PCreateTabletRequest.Builder reqBuilder = PCreateTabletRequest.newBuilder()
                    .setTabletId(tabletId)
                    .setSchema(pSchema)
                    .setKeysType(toProtoKeysType(keysType))
                    .setSchemaHash(schemaHash);

            if (properties != null && !properties.isEmpty()) {
                reqBuilder.putAllProperties(properties);
            }
            if (keyColumns != null && !keyColumns.isEmpty()) {
                reqBuilder.addAllKeyColumns(keyColumns);
            }

            PCreateTabletResponse response = stub.createTablet(reqBuilder.build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("CreateTablet failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public void dropTablet(String host, int port, long tabletId) {
        retryCall(host, port, "DropTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            TabletServiceGrpc.TabletServiceBlockingStub stub = TabletServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            PDropTabletResponse response = stub.dropTablet(
                    PDropTabletRequest.newBuilder().setTabletId(tabletId).build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("DropTablet failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public void alterTablet(String host, int port, long tabletId, TableSchema newSchema) {
        retryCall(host, port, "AlterTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            TabletServiceGrpc.TabletServiceBlockingStub stub = TabletServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            io.github.xinfra.lab.adb.protocol.PAlterTabletResponse response = stub.alterTablet(
                    io.github.xinfra.lab.adb.protocol.PAlterTabletRequest.newBuilder()
                            .setTabletId(tabletId)
                            .setNewSchema(toProtoSchema(newSchema))
                            .build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("AlterTablet failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public void ingestTablet(String host, int port, long tabletId, long txnId, ColumnBatch batch) {
        retryCall(host, port, "IngestTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            IngestionServiceGrpc.IngestionServiceBlockingStub stub = IngestionServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            byte[] serialized = ColumnBatchSerializer.serialize(batch);
            PIngestTabletRequest request = PIngestTabletRequest.newBuilder()
                    .setTabletId(tabletId)
                    .setTxnId(txnId)
                    .setBatchData(PColumnBatchData.newBuilder().setData(ByteString.copyFrom(serialized)))
                    .build();

            PIngestTabletResponse response = stub.ingestTablet(request);
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("IngestTablet failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public void publishVersion(String host, int port, long tabletId, long txnId, long version) {
        retryCall(host, port, "PublishVersion", () -> {
            ManagedChannel channel = getChannel(host, port);
            IngestionServiceGrpc.IngestionServiceBlockingStub stub = IngestionServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            PPublishVersionResponse response = stub.publishVersion(
                    PPublishVersionRequest.newBuilder()
                            .setTabletId(tabletId)
                            .setTxnId(txnId)
                            .setVersion(version)
                            .build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("PublishVersion failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public List<ColumnBatch> executeFragment(String host, int port, String queryId,
                                              long tabletId, long version,
                                              List<String> requiredColumns,
                                              Expr predicate, long limit) {
        return executeFragment(host, port, queryId, tabletId, version,
                requiredColumns, predicate, limit, null);
    }

    public List<ColumnBatch> executeFragment(String host, int port, String queryId,
                                              long tabletId, long version,
                                              List<String> requiredColumns,
                                              Expr predicate, long limit,
                                              PAggregateInfo aggregateInfo) {
        return executeFragment(host, port, queryId, tabletId, version,
                requiredColumns, predicate, limit, aggregateInfo, null);
    }

    public List<ColumnBatch> executeFragment(String host, int port, String queryId,
                                              long tabletId, long version,
                                              List<String> requiredColumns,
                                              Expr predicate, long limit,
                                              PAggregateInfo aggregateInfo,
                                              PBroadcastJoinInfo broadcastJoinInfo) {
        ManagedChannel channel = getChannel(host, port);
        QueryServiceGrpc.QueryServiceBlockingStub stub = QueryServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);

        PFragmentRequest.Builder reqBuilder = PFragmentRequest.newBuilder()
                .setQueryId(queryId)
                .setTabletId(tabletId)
                .setVersion(version);

        if (requiredColumns != null) {
            reqBuilder.addAllRequiredColumns(requiredColumns);
        }
        if (predicate != null) {
            reqBuilder.setPredicate(ExprSerializer.serialize(predicate));
        }
        if (limit > 0) {
            reqBuilder.setLimit(limit);
        }
        if (aggregateInfo != null) {
            reqBuilder.setAggregate(aggregateInfo);
        }
        if (broadcastJoinInfo != null) {
            reqBuilder.setBroadcastJoin(broadcastJoinInfo);
        }

        try {
            PFragmentResponse response = stub.executeFragment(reqBuilder.build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("ExecuteFragment failed: " + response.getStatus().getMessage());
            }

            List<ColumnBatch> batches = new ArrayList<>();
            for (PColumnBatchData batchData : response.getBatchesList()) {
                batches.add(ColumnBatchSerializer.deserialize(batchData.getData().toByteArray()));
            }
            return batches;
        } catch (StatusRuntimeException e) {
            throw wrapRpcException(host, port, "ExecuteFragment", e);
        }
    }

    public List<ColumnBatch> executeExchangeFragment(
            String host, int port, String queryId,
            int fragmentId, int instanceId,
            List<FragmentScanRange> scanRanges,
            List<String> requiredColumns, Expr predicate,
            PAggregateInfo aggregateInfo,
            List<PExchangeTarget> exchangeTargets,
            int numSenders,
            PTableSchema outputSchema) {
        ManagedChannel channel = getChannel(host, port);
        QueryServiceGrpc.QueryServiceBlockingStub stub = QueryServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(QUERY_TIMEOUT_MS, TimeUnit.MILLISECONDS);

        PFragmentRequest.Builder reqBuilder = PFragmentRequest.newBuilder()
                .setQueryId(queryId)
                .setFragmentId(fragmentId)
                .setInstanceId(instanceId);

        if (scanRanges != null) {
            for (FragmentScanRange range : scanRanges) {
                reqBuilder.addScanRanges(PTabletScanRange.newBuilder()
                        .setTabletId(range.tabletId)
                        .setVersion(range.version));
            }
        }
        if (requiredColumns != null) {
            reqBuilder.addAllRequiredColumns(requiredColumns);
        }
        if (predicate != null) {
            reqBuilder.setPredicate(ExprSerializer.serialize(predicate));
        }
        if (aggregateInfo != null) {
            reqBuilder.setAggregate(aggregateInfo);
        }
        if (exchangeTargets != null) {
            reqBuilder.addAllExchangeTargets(exchangeTargets);
        }
        if (numSenders > 0) {
            reqBuilder.setNumSenders(numSenders);
        }
        if (outputSchema != null) {
            reqBuilder.setOutputSchema(outputSchema);
        }

        try {
            PFragmentResponse response = stub.executeFragment(reqBuilder.build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("ExecuteFragment failed: " + response.getStatus().getMessage());
            }

            List<ColumnBatch> batches = new ArrayList<>();
            for (PColumnBatchData batchData : response.getBatchesList()) {
                batches.add(ColumnBatchSerializer.deserialize(batchData.getData().toByteArray()));
            }
            return batches;
        } catch (StatusRuntimeException e) {
            throw wrapRpcException(host, port, "ExecuteExchangeFragment", e);
        }
    }

    public static class FragmentScanRange {
        public final long tabletId;
        public final long version;

        public FragmentScanRange(long tabletId, long version) {
            this.tabletId = tabletId;
            this.version = version;
        }
    }

    public long mutateTablet(String host, int port, long tabletId, long txnId,
                              long version, String mutationType, Expr predicate,
                              List<ParsedStatement.Assignment> assignments,
                              TableSchema schema) {
        return retryCall(host, port, "MutateTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            MutationServiceGrpc.MutationServiceBlockingStub stub = MutationServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            PMutateTabletRequest.Builder reqBuilder = PMutateTabletRequest.newBuilder()
                    .setTabletId(tabletId)
                    .setTxnId(txnId)
                    .setVersion(version)
                    .setMutationType("DELETE".equals(mutationType) ? PMutationType.P_DELETE : PMutationType.P_UPDATE)
                    .setSchema(toProtoSchema(schema));

            if (predicate != null) {
                reqBuilder.setPredicate(ExprSerializer.serialize(predicate));
            }

            if (assignments != null) {
                for (ParsedStatement.Assignment assignment : assignments) {
                    reqBuilder.addAssignments(PAssignment.newBuilder()
                            .setColumnName(assignment.getColumnName())
                            .setValue(ExprSerializer.serialize(assignment.getValue())));
                }
            }

            PMutateTabletResponse response = stub.mutateTablet(reqBuilder.build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("MutateTablet failed: " + response.getStatus().getMessage());
            }
            return response.getAffectedRows();
        });
    }

    public void truncateTablet(String host, int port, long tabletId) {
        retryCall(host, port, "TruncateTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            TabletServiceGrpc.TabletServiceBlockingStub stub = TabletServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            io.github.xinfra.lab.adb.protocol.PTruncateTabletResponse response = stub.truncateTablet(
                    io.github.xinfra.lab.adb.protocol.PTruncateTabletRequest.newBuilder()
                            .setTabletId(tabletId)
                            .build());
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("TruncateTablet failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public void cloneTablet(String host, int port, long tabletId,
                             String sourceHost, int sourcePort) {
        retryCall(host, port, "CloneTablet", () -> {
            ManagedChannel channel = getChannel(host, port);
            TabletServiceGrpc.TabletServiceBlockingStub stub = TabletServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(CLONE_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            PCloneTabletRequest request = PCloneTabletRequest.newBuilder()
                    .setTabletId(tabletId)
                    .setSourceHost(sourceHost)
                    .setSourcePort(sourcePort)
                    .build();

            PCloneTabletResponse response = stub.cloneTablet(request);
            if (response.getStatus().getCode() != 0) {
                throw new RuntimeException("CloneTablet failed: " + response.getStatus().getMessage());
            }
            return null;
        });
    }

    public void shutdown() {
        for (ManagedChannel channel : channels.values()) {
            try {
                channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();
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

    private static PKeysType toProtoKeysType(KeysType keysType) {
        switch (keysType) {
            case DUPLICATE_KEYS: return PKeysType.P_DUPLICATE_KEYS;
            case UNIQUE_KEYS: return PKeysType.P_UNIQUE_KEYS;
            case AGGREGATE_KEYS: return PKeysType.P_AGGREGATE_KEYS;
            default: throw new IllegalArgumentException("Unknown keys type: " + keysType);
        }
    }
}
