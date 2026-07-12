package io.github.xinfra.lab.adb.tests;

import io.github.xinfra.lab.adb.be.server.BackendConfig;
import io.github.xinfra.lab.adb.be.server.BackendServer;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.coordinator.Coordinator;
import io.github.xinfra.lab.adb.fe.coordinator.QueryResult;
import io.github.xinfra.lab.adb.fe.grpc.FrontendServer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.ServerSocket;

import static org.assertj.core.api.Assertions.assertThat;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class MetadataPersistenceTest {

    @TempDir
    static File tempDir;

    private static int feMysqlPort;
    private static int feGrpcPort;
    private static int beGrpcPort;
    private static String beDataDir;
    private static String metaDir;

    private static FrontendServer feServer;
    private static BackendServer beServer;

    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @Test
    @Order(1)
    void createMetadataAndPersist() throws Exception {
        feMysqlPort = findFreePort();
        feGrpcPort = findFreePort();
        beGrpcPort = findFreePort();
        beDataDir = new File(tempDir, "be_data").getAbsolutePath();
        metaDir = new File(tempDir, "fe_meta").getAbsolutePath();

        feServer = new FrontendServer(feMysqlPort, feGrpcPort, metaDir);
        feServer.start();

        BackendConfig beConfig = new BackendConfig("localhost", beGrpcPort,
                "localhost", feGrpcPort, beDataDir);
        beServer = new BackendServer(beConfig);
        beServer.start();
        Thread.sleep(500);

        Coordinator coordinator = feServer.getCoordinator();

        QueryResult createDb = coordinator.execute("CREATE DATABASE persist_db");
        assertThat(createDb.isSuccess()).describedAs("Create DB failed: %s", createDb.getMessage()).isTrue();

        coordinator.setCurrentDatabase("persist_db");

        QueryResult createTable = coordinator.execute(
                "CREATE TABLE persist_tbl (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(100)," +
                "  score DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );
        assertThat(createTable.isSuccess()).describedAs("Create table failed: %s", createTable.getMessage()).isTrue();

        QueryResult insert = coordinator.execute(
                "INSERT INTO persist_tbl (id, name, score) VALUES " +
                "(1, 'Alice', 95.5)," +
                "(2, 'Bob', 87.0)," +
                "(3, 'Charlie', 92.3)"
        );
        assertThat(insert.isSuccess()).describedAs("Insert failed: %s", insert.getMessage()).isTrue();

        QueryResult verify = coordinator.execute("SELECT * FROM persist_tbl");
        assertThat(verify.isSuccess()).isTrue();
        assertThat(verify.getTotalRows()).isEqualTo(3);

        feServer.stop();
        feServer = null;
    }

    @Test
    @Order(2)
    void recoverMetadataAfterRestart() throws Exception {
        int newMysqlPort = findFreePort();
        int newGrpcPort = findFreePort();

        feServer = new FrontendServer(newMysqlPort, newGrpcPort, metaDir);
        feServer.start();

        Catalog catalog = feServer.getCatalog();
        assertThat(catalog.hasDatabase("persist_db")).isTrue();

        Database db = catalog.getDatabase("persist_db");
        Table table = db.getTable("persist_tbl");
        assertThat(table).isNotNull();
        assertThat(table.getName()).isEqualTo("persist_tbl");
        assertThat(table.getSchema().getColumnCount()).isEqualTo(3);
        assertThat(table.getDistributionInfo().getBuckets()).isEqualTo(2);
        assertThat(table.getAllTablets()).isNotEmpty();

        feServer.stop();
        feServer = null;
    }

    @Test
    @Order(3)
    void checkpointAndRecover() throws Exception {
        int mysqlPort = findFreePort();
        int grpcPort = findFreePort();
        String checkpointMetaDir = new File(tempDir, "fe_meta_ckpt").getAbsolutePath();

        feServer = new FrontendServer(mysqlPort, grpcPort, checkpointMetaDir);
        feServer.start();

        int bePort = findFreePort();
        String beDir = new File(tempDir, "be_data_ckpt").getAbsolutePath();
        BackendConfig beConfig = new BackendConfig("localhost", bePort,
                "localhost", grpcPort, beDir);
        BackendServer be = new BackendServer(beConfig);
        be.start();
        Thread.sleep(500);

        Coordinator coord = feServer.getCoordinator();
        coord.execute("CREATE DATABASE ckpt_db");
        coord.setCurrentDatabase("ckpt_db");
        coord.execute(
                "CREATE TABLE ckpt_tbl (" +
                "  id INT NOT NULL," +
                "  data VARCHAR(50)" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1"
        );

        coord.execute("INSERT INTO ckpt_tbl (id, data) VALUES (1, 'test1'), (2, 'test2')");

        feServer.stop();
        be.stop();
        feServer = null;

        int newMysqlPort = findFreePort();
        int newGrpcPort = findFreePort();
        feServer = new FrontendServer(newMysqlPort, newGrpcPort, checkpointMetaDir);
        feServer.start();

        Catalog catalog = feServer.getCatalog();
        assertThat(catalog.hasDatabase("ckpt_db")).isTrue();
        Database db = catalog.getDatabase("ckpt_db");
        Table table = db.getTable("ckpt_tbl");
        assertThat(table).isNotNull();
        assertThat(table.getSchema().getColumnCount()).isEqualTo(2);

        feServer.stop();
        feServer = null;
    }

    @Test
    @Order(4)
    void cleanup() {
        if (beServer != null) {
            beServer.stop();
            beServer = null;
        }
        if (feServer != null) {
            feServer.stop();
            feServer = null;
        }
    }
}
