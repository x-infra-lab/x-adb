package io.github.xinfra.lab.adb.be.server;

public class BackendConfig {

    private final String host;
    private final int grpcPort;
    private final String feHost;
    private final int feGrpcPort;
    private final String dataDir;
    private final int maxCompactionThreads;
    private final int heartbeatIntervalSec;

    public BackendConfig(String host, int grpcPort, String feHost, int feGrpcPort, String dataDir) {
        this(host, grpcPort, feHost, feGrpcPort, dataDir, 4, 10);
    }

    public BackendConfig(String host, int grpcPort, String feHost, int feGrpcPort, String dataDir,
                          int maxCompactionThreads, int heartbeatIntervalSec) {
        this.host = host;
        this.grpcPort = grpcPort;
        this.feHost = feHost;
        this.feGrpcPort = feGrpcPort;
        this.dataDir = dataDir;
        this.maxCompactionThreads = maxCompactionThreads;
        this.heartbeatIntervalSec = heartbeatIntervalSec;
    }

    public String getHost() { return host; }
    public int getGrpcPort() { return grpcPort; }
    public String getFeHost() { return feHost; }
    public int getFeGrpcPort() { return feGrpcPort; }
    public String getDataDir() { return dataDir; }
    public int getMaxCompactionThreads() { return maxCompactionThreads; }
    public int getHeartbeatIntervalSec() { return heartbeatIntervalSec; }
}
