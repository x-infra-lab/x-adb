package io.github.xinfra.lab.adb.fe.grpc;

import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.coordinator.BackendDeadDetector;
import io.github.xinfra.lab.adb.fe.coordinator.ClusterBalancer;
import io.github.xinfra.lab.adb.fe.coordinator.Coordinator;
import io.github.xinfra.lab.adb.fe.coordinator.DynamicPartitionScheduler;
import io.github.xinfra.lab.adb.fe.coordinator.TabletChecker;
import io.github.xinfra.lab.adb.fe.coordinator.TabletScheduler;
import io.github.xinfra.lab.adb.fe.editlog.EditLog;
import io.github.xinfra.lab.adb.fe.mysql.MysqlServer;
import io.github.xinfra.lab.adb.fe.persistence.CheckpointManager;
import io.github.xinfra.lab.adb.fe.raft.CatalogStateMachine;
import io.github.xinfra.lab.adb.fe.raft.FENodeRole;
import io.github.xinfra.lab.adb.fe.raft.FERaftService;
import io.github.xinfra.lab.adb.fe.raft.LeaderForwarder;
import io.github.xinfra.lab.adb.fe.raft.RaftEditLog;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;

public class FrontendServer {

    private static final Logger LOG = LoggerFactory.getLogger(FrontendServer.class);

    private final int mysqlPort;
    private final int grpcPort;
    private final String metaDir;
    private final Catalog catalog;
    private final BeClient beClient;
    private final Coordinator coordinator;
    private MysqlServer mysqlServer;
    private Server grpcServer;
    private EditLog editLog;
    private CheckpointManager checkpointManager;
    private TabletChecker tabletChecker;
    private TabletScheduler tabletScheduler;
    private ClusterBalancer clusterBalancer;
    private DynamicPartitionScheduler dynamicPartitionScheduler;
    private BackendDeadDetector backendDeadDetector;

    private String raftSelfAddress;
    private String raftPeerAddresses;
    private FERaftService raftService;
    private CatalogStateMachine stateMachine;
    private volatile FENodeRole role = FENodeRole.LEADER;

    public FrontendServer(int mysqlPort, int grpcPort) {
        this(mysqlPort, grpcPort, null);
    }

    public FrontendServer(int mysqlPort, int grpcPort, String metaDir) {
        this(mysqlPort, grpcPort, metaDir, null, null);
    }

    public FrontendServer(int mysqlPort, int grpcPort, String metaDir,
                          String raftSelfAddress, String raftPeerAddresses) {
        this.mysqlPort = mysqlPort;
        this.grpcPort = grpcPort;
        this.metaDir = metaDir;
        this.raftSelfAddress = raftSelfAddress;
        this.raftPeerAddresses = raftPeerAddresses;
        this.catalog = new Catalog();
        this.beClient = new BeClient();
        this.coordinator = new Coordinator(catalog, beClient);
    }

    public void start() throws IOException, InterruptedException {
        if (metaDir != null) {
            if (isRaftEnabled()) {
                initRaftPersistence();
            } else {
                initMetaPersistence();
            }
        }

        grpcServer = ServerBuilder.forPort(grpcPort)
                .addService(new BackendServiceImpl(catalog))
                .build()
                .start();
        LOG.info("FE gRPC server started on port {}", grpcPort);

        mysqlServer = new MysqlServer(mysqlPort, coordinator);
        mysqlServer.start();

        if (!isRaftEnabled()) {
            startLeaderServices();
        }
    }

    private boolean isRaftEnabled() {
        return raftSelfAddress != null && raftPeerAddresses != null;
    }

    private void initMetaPersistence() throws IOException {
        new File(metaDir).mkdirs();
        String editLogDir = metaDir + File.separator + "editlog";

        editLog = new EditLog(editLogDir);
        catalog.setEditLog(editLog);

        checkpointManager = new CheckpointManager(metaDir, catalog, editLog);
        try {
            checkpointManager.recover();
        } catch (Exception e) {
            LOG.error("Metadata recovery failed", e);
            throw new IOException("Metadata recovery failed: " + e.getMessage(), e);
        }

        checkpointManager.startPeriodicCheckpoint();
        LOG.info("Metadata persistence initialized, metaDir={}", metaDir);
    }

    private void initRaftPersistence() throws IOException {
        new File(metaDir).mkdirs();
        String raftDataDir = metaDir + File.separator + "raft";
        String editLogDir = metaDir + File.separator + "editlog";

        stateMachine = new CatalogStateMachine(catalog);
        stateMachine.setOnLeaderStartCallback(this::onBecomeLeader);
        stateMachine.setOnLeaderStopCallback(this::onStepDownFromLeader);

        raftService = new FERaftService(raftDataDir, raftSelfAddress, raftPeerAddresses,
                stateMachine);

        editLog = new RaftEditLog(editLogDir, raftService);
        catalog.setEditLog(editLog);

        LeaderForwarder forwarder = new LeaderForwarder(raftService);
        coordinator.setLeaderForwarder(forwarder);

        try {
            raftService.start();
        } catch (Exception e) {
            throw new IOException("Raft service start failed: " + e.getMessage(), e);
        }

        role = FENodeRole.FOLLOWER;
        LOG.info("Raft persistence initialized, self={}, peers={}", raftSelfAddress, raftPeerAddresses);
    }

    private void onBecomeLeader() {
        role = FENodeRole.LEADER;
        LOG.info("Became leader, starting leader services");
        startLeaderServices();
    }

    private void onStepDownFromLeader() {
        role = FENodeRole.FOLLOWER;
        LOG.info("Stepped down from leader, stopping leader services");
        stopLeaderServices();
    }

    private void startLeaderServices() {
        tabletScheduler = new TabletScheduler(catalog, beClient);
        tabletScheduler.start();
        tabletChecker = new TabletChecker(catalog, tabletScheduler);
        tabletChecker.start();
        clusterBalancer = new ClusterBalancer(catalog, tabletScheduler);
        clusterBalancer.start();
        dynamicPartitionScheduler = new DynamicPartitionScheduler(catalog, beClient);
        dynamicPartitionScheduler.start();
        backendDeadDetector = new BackendDeadDetector(catalog);
        backendDeadDetector.start();
    }

    private void stopLeaderServices() {
        if (backendDeadDetector != null) { backendDeadDetector.stop(); backendDeadDetector = null; }
        if (dynamicPartitionScheduler != null) { dynamicPartitionScheduler.stop(); dynamicPartitionScheduler = null; }
        if (clusterBalancer != null) { clusterBalancer.stop(); clusterBalancer = null; }
        if (tabletChecker != null) { tabletChecker.stop(); tabletChecker = null; }
        if (tabletScheduler != null) { tabletScheduler.stop(); tabletScheduler = null; }
    }

    public void stop() {
        LOG.info("Stopping frontend server...");

        if (mysqlServer != null) mysqlServer.stop();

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

        stopLeaderServices();

        if (checkpointManager != null) {
            try {
                checkpointManager.doCheckpoint();
            } catch (IOException e) {
                LOG.warn("Final checkpoint failed", e);
            }
            checkpointManager.stop();
        }

        if (raftService != null) raftService.shutdown();
        if (editLog != null) {
            try { editLog.close(); } catch (IOException e) { LOG.warn("EditLog close failed", e); }
        }
        beClient.shutdown();
        LOG.info("Frontend server stopped");
    }

    public void awaitTermination() throws InterruptedException {
        if (grpcServer != null) grpcServer.awaitTermination();
    }

    public Catalog getCatalog() { return catalog; }
    public Coordinator getCoordinator() { return coordinator; }
    public BeClient getBeClient() { return beClient; }
    public int getMysqlPort() { return mysqlPort; }
    public int getGrpcPort() { return grpcPort; }
    public FENodeRole getRole() { return role; }
    public FERaftService getRaftService() { return raftService; }
}
