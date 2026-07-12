package io.github.xinfra.lab.adb.be.server;

import io.github.xinfra.lab.adb.be.execution.pipeline.ExchangeBuffer;
import io.github.xinfra.lab.adb.be.execution.pipeline.PipelineExecutor;
import io.github.xinfra.lab.adb.be.grpc.ExchangeServiceImpl;
import io.github.xinfra.lab.adb.be.grpc.IngestionServiceImpl;
import io.github.xinfra.lab.adb.be.grpc.MutationServiceImpl;
import io.github.xinfra.lab.adb.be.grpc.QueryServiceImpl;
import io.github.xinfra.lab.adb.be.grpc.TabletServiceImpl;
import io.github.xinfra.lab.adb.be.storage.compaction.CompactionScheduler;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.protocol.BackendServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PRegisterRequest;
import io.github.xinfra.lab.adb.protocol.PRegisterResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;

public class BackendServer {

    private static final Logger LOG = LoggerFactory.getLogger(BackendServer.class);

    private final BackendConfig config;
    private final TabletManager tabletManager;
    private Server grpcServer;
    private HeartbeatManager heartbeatManager;
    private CompactionScheduler compactionScheduler;
    private PipelineExecutor pipelineExecutor;
    private ExchangeBuffer exchangeBuffer;
    private long backendId;

    public BackendServer(BackendConfig config) {
        this.config = config;
        this.tabletManager = new TabletManager(config.getDataDir());
    }

    public void start() throws IOException {
        new File(config.getDataDir()).mkdirs();

        int threads = Math.max(2, Runtime.getRuntime().availableProcessors());
        pipelineExecutor = new PipelineExecutor(threads);
        exchangeBuffer = new ExchangeBuffer();
        LOG.info("PipelineExecutor started with {} threads", threads);

        grpcServer = ServerBuilder.forPort(config.getGrpcPort())
                .addService(new TabletServiceImpl(tabletManager))
                .addService(new IngestionServiceImpl(tabletManager))
                .addService(new QueryServiceImpl(tabletManager, pipelineExecutor, exchangeBuffer))
                .addService(new MutationServiceImpl(tabletManager))
                .addService(new ExchangeServiceImpl(exchangeBuffer))
                .build()
                .start();
        LOG.info("BE gRPC server started on port {}", config.getGrpcPort());

        registerWithFe();

        compactionScheduler = new CompactionScheduler(tabletManager);
        compactionScheduler.start();
    }

    private static final int MAX_REGISTER_ATTEMPTS = 30;
    private static final long REGISTER_RETRY_INTERVAL_MS = 2000;

    private void registerWithFe() {
        for (int attempt = 1; attempt <= MAX_REGISTER_ATTEMPTS; attempt++) {
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(config.getFeHost(), config.getFeGrpcPort())
                    .usePlaintext()
                    .build();

            try {
                BackendServiceGrpc.BackendServiceBlockingStub stub =
                        BackendServiceGrpc.newBlockingStub(channel);

                PRegisterResponse response = stub.register(PRegisterRequest.newBuilder()
                        .setHost(config.getHost())
                        .setPort(config.getGrpcPort())
                        .setStartupTime(System.currentTimeMillis())
                        .build());

                if (response.getStatus().getCode() != 0) {
                    throw new RuntimeException("Registration failed: " + response.getStatus().getMessage());
                }

                this.backendId = response.getBackendId();
                LOG.info("Registered with FE, backend ID: {}", backendId);

                heartbeatManager = new HeartbeatManager(backendId, config, tabletManager);
                heartbeatManager.start();
                return;
            } catch (Exception e) {
                LOG.warn("FE registration attempt {}/{} failed: {}",
                        attempt, MAX_REGISTER_ATTEMPTS, e.getMessage());
                if (attempt == MAX_REGISTER_ATTEMPTS) {
                    throw new RuntimeException("Failed to register with FE after " +
                            MAX_REGISTER_ATTEMPTS + " attempts", e);
                }
                try { Thread.sleep(REGISTER_RETRY_INTERVAL_MS); } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Registration interrupted", ie);
                }
            } finally {
                channel.shutdown();
            }
        }
    }

    public void stop() {
        LOG.info("Stopping backend server...");
        if (heartbeatManager != null) heartbeatManager.stop();
        if (compactionScheduler != null) compactionScheduler.stop();
        if (grpcServer != null) {
            grpcServer.shutdown();
            try {
                if (!grpcServer.awaitTermination(30, java.util.concurrent.TimeUnit.SECONDS)) {
                    LOG.warn("gRPC server did not terminate in 30s, forcing shutdown");
                    grpcServer.shutdownNow();
                }
            } catch (InterruptedException e) {
                grpcServer.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        if (pipelineExecutor != null) pipelineExecutor.shutdown();
        LOG.info("Backend server stopped");
    }

    public void awaitTermination() throws InterruptedException {
        if (grpcServer != null) grpcServer.awaitTermination();
    }

    public TabletManager getTabletManager() { return tabletManager; }
    public long getBackendId() { return backendId; }
    public BackendConfig getConfig() { return config; }
    public ExchangeBuffer getExchangeBuffer() { return exchangeBuffer; }
}
