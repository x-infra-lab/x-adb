package io.github.xinfra.lab.adb.be.server;

import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.protocol.BackendServiceGrpc;
import io.github.xinfra.lab.adb.protocol.PHeartbeatRequest;
import io.github.xinfra.lab.adb.protocol.PHeartbeatResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class HeartbeatManager {

    private static final Logger LOG = LoggerFactory.getLogger(HeartbeatManager.class);
    private static final long HEARTBEAT_INTERVAL_SEC = 10;
    private static final int RE_REGISTER_THRESHOLD = 3;
    private static final int FATAL_THRESHOLD = 10;

    private final long backendId;
    private final BackendConfig config;
    private final TabletManager tabletManager;
    private final ScheduledExecutorService scheduler;
    private ManagedChannel channel;
    private int consecutiveFailures = 0;

    public HeartbeatManager(long backendId, BackendConfig config, TabletManager tabletManager) {
        this.backendId = backendId;
        this.config = config;
        this.tabletManager = tabletManager;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        channel = ManagedChannelBuilder
                .forAddress(config.getFeHost(), config.getFeGrpcPort())
                .usePlaintext()
                .build();

        scheduler.scheduleAtFixedRate(this::sendHeartbeat,
                HEARTBEAT_INTERVAL_SEC, HEARTBEAT_INTERVAL_SEC, TimeUnit.SECONDS);
        LOG.info("Heartbeat manager started for backend {}", backendId);
    }

    public void stop() {
        scheduler.shutdown();
        if (channel != null) {
            channel.shutdown();
        }
    }

    private void sendHeartbeat() {
        try {
            BackendServiceGrpc.BackendServiceBlockingStub stub =
                    BackendServiceGrpc.newBlockingStub(channel);

            java.io.File dataFile = new java.io.File(config.getDataDir());
            PHeartbeatRequest request = PHeartbeatRequest.newBuilder()
                    .setBackendId(backendId)
                    .setHost(config.getHost())
                    .setPort(config.getGrpcPort())
                    .setTabletCount(tabletManager.getTabletCount())
                    .setTotalCapacityBytes(dataFile.getTotalSpace())
                    .setUsedCapacityBytes(dataFile.getTotalSpace() - dataFile.getUsableSpace())
                    .build();

            PHeartbeatResponse response = stub.heartbeat(request);
            if (response.getStatus().getCode() != 0) {
                LOG.warn("Heartbeat failed: {}", response.getStatus().getMessage());
                handleFailure();
            } else {
                consecutiveFailures = 0;
            }
        } catch (Exception e) {
            LOG.warn("Heartbeat error: {}", e.getMessage());
            handleFailure();
        }
    }

    private void handleFailure() {
        consecutiveFailures++;
        if (consecutiveFailures >= FATAL_THRESHOLD) {
            LOG.error("Heartbeat failed {} consecutive times, FE may be unreachable", consecutiveFailures);
        } else if (consecutiveFailures >= RE_REGISTER_THRESHOLD) {
            LOG.warn("Heartbeat failed {} consecutive times, reconnecting channel", consecutiveFailures);
            reconnectChannel();
        }
    }

    private void reconnectChannel() {
        if (channel != null) {
            channel.shutdown();
        }
        channel = ManagedChannelBuilder
                .forAddress(config.getFeHost(), config.getFeGrpcPort())
                .usePlaintext()
                .build();
    }
}
