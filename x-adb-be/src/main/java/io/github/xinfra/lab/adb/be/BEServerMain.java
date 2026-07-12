package io.github.xinfra.lab.adb.be;

import io.github.xinfra.lab.adb.be.server.BackendConfig;
import io.github.xinfra.lab.adb.be.server.BackendServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BEServerMain {

    private static final Logger LOG = LoggerFactory.getLogger(BEServerMain.class);

    public static void main(String[] args) throws Exception {
        String host = "localhost";
        int grpcPort = 50061;
        String feHost = "localhost";
        int feGrpcPort = 50051;
        String dataDir = "data/be";
        int maxCompactionThreads = 4;
        int heartbeatIntervalSec = 10;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host":
                    host = args[++i];
                    break;
                case "--grpc-port":
                    grpcPort = Integer.parseInt(args[++i]);
                    break;
                case "--fe-host":
                    feHost = args[++i];
                    break;
                case "--fe-grpc-port":
                    feGrpcPort = Integer.parseInt(args[++i]);
                    break;
                case "--data-dir":
                    dataDir = args[++i];
                    break;
                case "--max-compaction-threads":
                    maxCompactionThreads = Integer.parseInt(args[++i]);
                    break;
                case "--heartbeat-interval":
                    heartbeatIntervalSec = Integer.parseInt(args[++i]);
                    break;
                default:
                    System.err.println("Unknown option: " + args[i]);
                    printUsage();
                    System.exit(1);
            }
        }

        BackendConfig config = new BackendConfig(host, grpcPort, feHost, feGrpcPort, dataDir,
                maxCompactionThreads, heartbeatIntervalSec);
        BackendServer server = new BackendServer(config);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down BE server...");
            server.stop();
        }));

        LOG.info("Starting BE server: host={}, grpc-port={}, fe={}:{}, data-dir={}",
                host, grpcPort, feHost, feGrpcPort, dataDir);
        server.start();
        server.awaitTermination();
    }

    private static void printUsage() {
        System.err.println("Usage: BEServerMain [options]");
        System.err.println("  --host <host>            BE hostname (default: localhost)");
        System.err.println("  --grpc-port <port>       BE gRPC port (default: 50061)");
        System.err.println("  --fe-host <host>         FE hostname (default: localhost)");
        System.err.println("  --fe-grpc-port <port>    FE gRPC port (default: 50051)");
        System.err.println("  --data-dir <path>        Data directory (default: data/be)");
        System.err.println("  --max-compaction-threads Max compaction threads (default: 4)");
        System.err.println("  --heartbeat-interval     Heartbeat interval in seconds (default: 10)");
    }
}
