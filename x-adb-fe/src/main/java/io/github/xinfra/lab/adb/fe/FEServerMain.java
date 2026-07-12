package io.github.xinfra.lab.adb.fe;

import io.github.xinfra.lab.adb.fe.grpc.FrontendServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FEServerMain {

    private static final Logger LOG = LoggerFactory.getLogger(FEServerMain.class);

    public static void main(String[] args) throws Exception {
        int mysqlPort = 3307;
        int grpcPort = 50051;
        String metaDir = "data/fe/meta";
        String raftSelf = null;
        String raftPeers = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--mysql-port":
                    mysqlPort = Integer.parseInt(args[++i]);
                    break;
                case "--grpc-port":
                    grpcPort = Integer.parseInt(args[++i]);
                    break;
                case "--meta-dir":
                    metaDir = args[++i];
                    break;
                case "--no-meta":
                    metaDir = null;
                    break;
                case "--raft-self":
                    raftSelf = args[++i];
                    break;
                case "--raft-peers":
                    raftPeers = args[++i];
                    break;
                default:
                    System.err.println("Unknown option: " + args[i]);
                    printUsage();
                    System.exit(1);
            }
        }

        FrontendServer server = new FrontendServer(mysqlPort, grpcPort, metaDir, raftSelf, raftPeers);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Shutting down FE server...");
            server.stop();
        }));

        LOG.info("Starting FE server: mysql-port={}, grpc-port={}, meta-dir={}",
                mysqlPort, grpcPort, metaDir);
        server.start();
        server.awaitTermination();
    }

    private static void printUsage() {
        System.err.println("Usage: FEServerMain [options]");
        System.err.println("  --mysql-port <port>    MySQL protocol port (default: 3307)");
        System.err.println("  --grpc-port <port>     gRPC port (default: 50051)");
        System.err.println("  --meta-dir <path>      Metadata directory (default: data/fe/meta)");
        System.err.println("  --no-meta              Disable metadata persistence");
        System.err.println("  --raft-self <addr>     Raft self address (e.g., localhost:8081)");
        System.err.println("  --raft-peers <addrs>   Raft peer addresses (comma-separated)");
    }
}
