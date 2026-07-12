package io.github.xinfra.lab.adb.fe.grpc;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.protocol.BackendServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PHeartbeatRequest;
import io.github.xinfra.lab.adb.protocol.PHeartbeatResponse;
import io.github.xinfra.lab.adb.protocol.PRegisterRequest;
import io.github.xinfra.lab.adb.protocol.PRegisterResponse;
import io.github.xinfra.lab.adb.protocol.PStatus;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BackendServiceImpl extends BackendServiceGrpc.BackendServiceImplBase {

    private static final Logger LOG = LoggerFactory.getLogger(BackendServiceImpl.class);

    private final Catalog catalog;

    public BackendServiceImpl(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public void register(PRegisterRequest request, StreamObserver<PRegisterResponse> responseObserver) {
        try {
            Backend backend = catalog.registerBackend(request.getHost(), request.getPort());
            LOG.info("Backend registered: {}", backend);
            responseObserver.onNext(PRegisterResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                    .setBackendId(backend.getId())
                    .build());
        } catch (Exception e) {
            LOG.error("Register failed", e);
            responseObserver.onNext(PRegisterResponse.newBuilder()
                    .setStatus(PStatus.newBuilder().setCode(1).setMessage(e.getMessage()))
                    .build());
        }
        responseObserver.onCompleted();
    }

    @Override
    public void heartbeat(PHeartbeatRequest request, StreamObserver<PHeartbeatResponse> responseObserver) {
        Backend backend = catalog.getBackend(request.getBackendId());
        if (backend != null) {
            backend.updateHeartbeat();
            backend.setAlive(true);
            backend.setUsedCapacityBytes(request.getUsedCapacityBytes());
            backend.setTotalCapacityBytes(request.getTotalCapacityBytes());
        }
        responseObserver.onNext(PHeartbeatResponse.newBuilder()
                .setStatus(PStatus.newBuilder().setCode(0).setMessage("OK"))
                .build());
        responseObserver.onCompleted();
    }
}
