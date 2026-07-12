package io.github.xinfra.lab.adb.tests;

import io.github.xinfra.lab.adb.be.execution.pipeline.ExchangeBuffer;
import io.github.xinfra.lab.adb.be.server.BackendConfig;
import io.github.xinfra.lab.adb.be.server.BackendServer;
import io.github.xinfra.lab.adb.be.storage.compaction.CompactionManager;
import io.github.xinfra.lab.adb.be.storage.tablet.Rowset;
import io.github.xinfra.lab.adb.be.storage.tablet.TabletManager;
import io.github.xinfra.lab.adb.common.serde.ColumnBatchSerializer;
import io.github.xinfra.lab.adb.common.schema.TableSchema;
import io.github.xinfra.lab.adb.common.type.DataType;
import io.github.xinfra.lab.adb.common.type.VectorFactory;
import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.DynamicPartitionProperty;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.coordinator.BackendDeadDetector;
import io.github.xinfra.lab.adb.fe.coordinator.ClusterBalancer;
import io.github.xinfra.lab.adb.fe.coordinator.Coordinator;
import io.github.xinfra.lab.adb.fe.coordinator.DynamicPartitionScheduler;
import io.github.xinfra.lab.adb.fe.coordinator.PlanExecutor;
import io.github.xinfra.lab.adb.fe.coordinator.QueryResult;
import io.github.xinfra.lab.adb.fe.coordinator.QueryThrottler;
import io.github.xinfra.lab.adb.fe.coordinator.ResourceGroup;
import io.github.xinfra.lab.adb.fe.coordinator.TabletScheduler;
import io.github.xinfra.lab.adb.fe.grpc.FrontendServer;
import io.github.xinfra.lab.adb.common.type.ColumnBatch;
import io.github.xinfra.lab.adb.common.type.ColumnVector;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class EndToEndTest {

    @TempDir
    static File tempDir;

    private static FrontendServer feServer;
    private static BackendServer beServer1;
    private static BackendServer beServer2;
    private static Coordinator coordinator;

    private static int findFreePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    @BeforeAll
    static void setup() throws Exception {
        int feMysqlPort = findFreePort();
        int feGrpcPort = findFreePort();
        int beGrpcPort1 = findFreePort();
        int beGrpcPort2 = findFreePort();

        feServer = new FrontendServer(feMysqlPort, feGrpcPort);
        feServer.start();

        String dataDir1 = new File(tempDir, "be_data_1").getAbsolutePath();
        BackendConfig beConfig1 = new BackendConfig("localhost", beGrpcPort1,
                "localhost", feGrpcPort, dataDir1);
        beServer1 = new BackendServer(beConfig1);
        beServer1.start();

        String dataDir2 = new File(tempDir, "be_data_2").getAbsolutePath();
        BackendConfig beConfig2 = new BackendConfig("localhost", beGrpcPort2,
                "localhost", feGrpcPort, dataDir2);
        beServer2 = new BackendServer(beConfig2);
        beServer2.start();

        Thread.sleep(500);

        coordinator = feServer.getCoordinator();
    }

    @AfterAll
    static void teardown() {
        if (beServer2 != null) beServer2.stop();
        if (beServer1 != null) beServer1.stop();
        if (feServer != null) feServer.stop();
    }

    @Test
    @Order(1)
    void createDatabase() {
        QueryResult result = coordinator.execute("CREATE DATABASE test_db");
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(2)
    void showDatabases() {
        QueryResult result = coordinator.execute("SHOW DATABASES");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.hasData()).isTrue();
        assertThat(result.getTotalRows()).isGreaterThanOrEqualTo(1);
    }

    @Test
    @Order(3)
    void useDatabase() {
        QueryResult result = coordinator.execute("USE test_db");
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(4)
    void createTable() {
        QueryResult result = coordinator.execute(
                "CREATE TABLE employees (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(100)," +
                "  department VARCHAR(50)," +
                "  salary DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(5)
    void showTables() {
        QueryResult result = coordinator.execute("SHOW TABLES");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);
    }

    @Test
    @Order(6)
    void insertData() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "INSERT INTO employees (id, name, department, salary) VALUES " +
                "(1, 'Alice', 'Engineering', 85000.0)," +
                "(2, 'Bob', 'Engineering', 90000.0)," +
                "(3, 'Charlie', 'Marketing', 75000.0)," +
                "(4, 'Diana', 'Marketing', 80000.0)," +
                "(5, 'Eve', 'Engineering', 95000.0)," +
                "(6, 'Frank', 'Sales', 70000.0)," +
                "(7, 'Grace', 'Sales', 72000.0)," +
                "(8, 'Henry', 'Engineering', 88000.0)"
        );
        assertThat(result.isSuccess()).describedAs("Insert failed: %s", result.getMessage()).isTrue();
        assertThat(result.getMessage()).contains("8");
    }

    @Test
    @Order(7)
    void selectAll() {
        QueryResult result = coordinator.execute("SELECT * FROM employees");
        assertThat(result.isSuccess()).describedAs("selectAll failed: %s", result.getMessage()).isTrue();
        assertThat(result.hasData()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(8);
    }

    @Test
    @Order(8)
    void selectWithWhere() {
        QueryResult result = coordinator.execute(
                "SELECT * FROM employees WHERE department = 'Engineering'");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(4);
    }

    @Test
    @Order(9)
    void selectWithColumnProjection() {
        QueryResult result = coordinator.execute("SELECT name, salary FROM employees");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.hasData()).isTrue();
        assertThat(result.getSchema().getColumnCount()).isEqualTo(2);
        assertThat(result.getSchema().getColumn(0).getName()).isEqualTo("name");
        assertThat(result.getSchema().getColumn(1).getName()).isEqualTo("salary");
        assertThat(result.getTotalRows()).isEqualTo(8);
    }

    @Test
    @Order(10)
    void selectWithGroupByCount() {
        QueryResult result = coordinator.execute(
                "SELECT department, COUNT(*) FROM employees GROUP BY department");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);
    }

    @Test
    @Order(11)
    void selectWithGroupBySum() {
        QueryResult result = coordinator.execute(
                "SELECT department, SUM(salary) FROM employees GROUP BY department");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);
    }

    @Test
    @Order(12)
    void selectWithOrderBy() {
        QueryResult result = coordinator.execute(
                "SELECT name, salary FROM employees ORDER BY salary DESC");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(8);

        ColumnBatch batch = result.getBatches().get(0);
        ColumnVector salaryCol = batch.getColumn(1);
        double first = salaryCol.getDouble(0);
        double last = salaryCol.getDouble(batch.getRowCount() - 1);
        assertThat(first).isGreaterThanOrEqualTo(last);
    }

    @Test
    @Order(13)
    void selectWithLimit() {
        QueryResult result = coordinator.execute(
                "SELECT * FROM employees LIMIT 3");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);
    }

    @Test
    @Order(14)
    void selectWithExpressionProjection() {
        QueryResult result = coordinator.execute(
                "SELECT name, salary + 1000 AS new_salary FROM employees WHERE id = 1");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);
        assertThat(result.getSchema().getColumnCount()).isEqualTo(2);
    }

    @Test
    @Order(15)
    void selectWithWhereAndOrderByAndLimit() {
        QueryResult result = coordinator.execute(
                "SELECT name, salary FROM employees " +
                "WHERE department = 'Engineering' " +
                "ORDER BY salary DESC " +
                "LIMIT 2");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(2);

        ColumnBatch batch = result.getBatches().get(0);
        ColumnVector salaryCol = batch.getColumn(1);
        assertThat(salaryCol.getDouble(0)).isGreaterThanOrEqualTo(salaryCol.getDouble(1));
    }

    @Test
    @Order(16)
    void selectWithAggregateAvg() {
        QueryResult result = coordinator.execute(
                "SELECT AVG(salary) FROM employees");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);
    }

    @Test
    @Order(17)
    void selectWithMinMax() {
        QueryResult result = coordinator.execute(
                "SELECT MIN(salary), MAX(salary) FROM employees");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);
    }

    @Test
    @Order(18)
    void selectWithNumericComparison() {
        QueryResult result = coordinator.execute(
                "SELECT * FROM employees WHERE salary > 80000");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isGreaterThan(0);

        for (ColumnBatch batch : result.getBatches()) {
            ColumnVector salaryCol = batch.getColumn(3);
            for (int i = 0; i < batch.getRowCount(); i++) {
                assertThat(salaryCol.getDouble(i)).isGreaterThan(80000);
            }
        }
    }

    // ---------- JOIN Tests ----------

    @Test
    @Order(19)
    void createDepartmentsTable() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "CREATE TABLE departments (" +
                "  dept_id INT NOT NULL," +
                "  dept_name VARCHAR(50)," +
                "  manager VARCHAR(100)" +
                ") DUPLICATE KEY (dept_id) " +
                "DISTRIBUTED BY HASH(dept_id) BUCKETS 2"
        );
        assertThat(result.isSuccess()).describedAs("Create departments failed: %s", result.getMessage()).isTrue();
    }

    @Test
    @Order(20)
    void insertDepartmentData() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "INSERT INTO departments (dept_id, dept_name, manager) VALUES " +
                "(1, 'Engineering', 'VP Engineering')," +
                "(2, 'Marketing', 'VP Marketing')," +
                "(3, 'Sales', 'VP Sales')"
        );
        assertThat(result.isSuccess()).describedAs("Insert departments failed: %s", result.getMessage()).isTrue();
    }

    @Test
    @Order(21)
    void joinTwoTables() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "SELECT name, department, manager " +
                "FROM employees JOIN departments ON department = dept_name"
        );
        assertThat(result.isSuccess()).describedAs("JOIN failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(8);
        assertThat(result.getSchema().getColumnCount()).isEqualTo(3);
    }

    @Test
    @Order(22)
    void leftJoin() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "SELECT name, department, manager " +
                "FROM employees LEFT JOIN departments ON department = dept_name"
        );
        assertThat(result.isSuccess()).describedAs("LEFT JOIN failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(8);
    }

    @Test
    @Order(23)
    void joinWithWhereAndOrderBy() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "SELECT name, salary, manager " +
                "FROM employees JOIN departments ON department = dept_name " +
                "WHERE salary > 80000 " +
                "ORDER BY salary DESC " +
                "LIMIT 3"
        );
        assertThat(result.isSuccess()).describedAs("JOIN+WHERE failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);

        ColumnBatch batch = result.getBatches().get(0);
        ColumnVector salaryCol = batch.getColumn(1);
        assertThat(salaryCol.getDouble(0)).isGreaterThanOrEqualTo(salaryCol.getDouble(1));
    }

    // ---------- UPDATE Tests ----------

    @Test
    @Order(24)
    void updateData() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "UPDATE employees SET salary = 100000 WHERE name = 'Alice'"
        );
        assertThat(result.isSuccess()).describedAs("UPDATE failed: %s", result.getMessage()).isTrue();
        assertThat(result.getMessage()).contains("Updated");
    }

    @Test
    @Order(25)
    void verifyUpdateResults() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "SELECT name, salary FROM employees WHERE name = 'Alice'"
        );
        assertThat(result.isSuccess()).describedAs("SELECT after UPDATE failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);

        ColumnBatch batch = result.getBatches().get(0);
        assertThat(batch.getColumn(1).getDouble(0)).isEqualTo(100000.0);
    }

    // ---------- DELETE Tests ----------

    @Test
    @Order(26)
    void deleteData() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute(
                "DELETE FROM employees WHERE name = 'Frank'"
        );
        assertThat(result.isSuccess()).describedAs("DELETE failed: %s", result.getMessage()).isTrue();
        assertThat(result.getMessage()).contains("Deleted");
    }

    @Test
    @Order(27)
    void verifyDeleteResults() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute("SELECT * FROM employees");
        assertThat(result.isSuccess()).describedAs("SELECT after DELETE failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(7);
    }

    // ---------- Cleanup ----------

    @Test
    @Order(28)
    void dropDepartmentsTable() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute("DROP TABLE departments");
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(29)
    void dropTable() {
        coordinator.setCurrentDatabase("test_db");
        QueryResult result = coordinator.execute("DROP TABLE employees");
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(30)
    void dropDatabase() {
        QueryResult result = coordinator.execute("DROP DATABASE test_db");
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(31)
    void createDatabaseIfNotExists() {
        coordinator.execute("CREATE DATABASE IF NOT EXISTS temp_db");
        QueryResult result = coordinator.execute("CREATE DATABASE IF NOT EXISTS temp_db");
        assertThat(result.isSuccess()).isTrue();
        coordinator.execute("DROP DATABASE temp_db");
    }

    @Test
    @Order(32)
    void dropTableIfExists() {
        coordinator.execute("CREATE DATABASE test_db2");
        coordinator.setCurrentDatabase("test_db2");
        QueryResult result = coordinator.execute("DROP TABLE IF EXISTS nonexistent");
        assertThat(result.isSuccess()).isTrue();
        coordinator.execute("DROP DATABASE test_db2");
    }

    // ---------- Multi-BE Distributed Tests ----------

    @Test
    @Order(40)
    void multiBeSetup() {
        coordinator.execute("CREATE DATABASE dist_db");
        coordinator.setCurrentDatabase("dist_db");
        QueryResult result = coordinator.execute(
                "CREATE TABLE products (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(100)," +
                "  category VARCHAR(50)," +
                "  price DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 4"
        );
        assertThat(result.isSuccess()).describedAs("Create products failed: %s", result.getMessage()).isTrue();
    }

    @Test
    @Order(41)
    void multiBeInsertAndSelect() {
        coordinator.setCurrentDatabase("dist_db");
        QueryResult insert = coordinator.execute(
                "INSERT INTO products (id, name, category, price) VALUES " +
                "(1, 'Widget', 'Hardware', 10.0)," +
                "(2, 'Gadget', 'Electronics', 25.0)," +
                "(3, 'Doohickey', 'Hardware', 15.0)," +
                "(4, 'Thingamajig', 'Electronics', 30.0)," +
                "(5, 'Whatchamacallit', 'Hardware', 20.0)," +
                "(6, 'Gizmo', 'Electronics', 35.0)," +
                "(7, 'Contraption', 'Hardware', 12.0)," +
                "(8, 'Apparatus', 'Electronics', 40.0)"
        );
        assertThat(insert.isSuccess()).describedAs("Insert failed: %s", insert.getMessage()).isTrue();

        QueryResult select = coordinator.execute("SELECT * FROM products");
        assertThat(select.isSuccess()).describedAs("Select failed: %s", select.getMessage()).isTrue();
        assertThat(select.getTotalRows()).isEqualTo(8);
    }

    @Test
    @Order(42)
    void multiReplicaWrite() {
        coordinator.setCurrentDatabase("dist_db");
        QueryResult result = coordinator.execute(
                "SELECT * FROM products WHERE id = 1");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);
    }

    @Test
    @Order(43)
    void distributedAggregation() {
        coordinator.setCurrentDatabase("dist_db");

        QueryResult countResult = coordinator.execute(
                "SELECT category, COUNT(*) FROM products GROUP BY category");
        assertThat(countResult.isSuccess())
                .describedAs("GROUP BY COUNT failed: %s", countResult.getMessage()).isTrue();
        assertThat(countResult.getTotalRows()).isEqualTo(2);

        QueryResult sumResult = coordinator.execute(
                "SELECT category, SUM(price) FROM products GROUP BY category");
        assertThat(sumResult.isSuccess())
                .describedAs("GROUP BY SUM failed: %s", sumResult.getMessage()).isTrue();
        assertThat(sumResult.getTotalRows()).isEqualTo(2);

        QueryResult avgResult = coordinator.execute("SELECT AVG(price) FROM products");
        assertThat(avgResult.isSuccess())
                .describedAs("AVG failed: %s", avgResult.getMessage()).isTrue();
        assertThat(avgResult.getTotalRows()).isEqualTo(1);

        QueryResult minMaxResult = coordinator.execute(
                "SELECT MIN(price), MAX(price) FROM products");
        assertThat(minMaxResult.isSuccess())
                .describedAs("MIN/MAX failed: %s", minMaxResult.getMessage()).isTrue();
        assertThat(minMaxResult.getTotalRows()).isEqualTo(1);
        ColumnBatch batch = minMaxResult.getBatches().get(0);
        assertThat(batch.getColumn(0).getDouble(0)).isEqualTo(10.0);
        assertThat(batch.getColumn(1).getDouble(0)).isEqualTo(40.0);
    }

    @Test
    @Order(44)
    void distributedJoin() {
        coordinator.setCurrentDatabase("dist_db");
        coordinator.execute(
                "CREATE TABLE categories (" +
                "  cat_id INT NOT NULL," +
                "  cat_name VARCHAR(50)," +
                "  department VARCHAR(100)" +
                ") DUPLICATE KEY (cat_id) " +
                "DISTRIBUTED BY HASH(cat_id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO categories (cat_id, cat_name, department) VALUES " +
                "(1, 'Hardware', 'Physical Products')," +
                "(2, 'Electronics', 'Digital Products')"
        );

        QueryResult joinResult = coordinator.execute(
                "SELECT name, category, department " +
                "FROM products JOIN categories ON category = cat_name"
        );
        assertThat(joinResult.isSuccess())
                .describedAs("Distributed JOIN failed: %s", joinResult.getMessage()).isTrue();
        assertThat(joinResult.getTotalRows()).isEqualTo(8);
        assertThat(joinResult.getSchema().getColumnCount()).isEqualTo(3);

        coordinator.execute("DROP TABLE categories");
    }

    @Test
    @Order(45)
    void distributedUpdateAndDelete() {
        coordinator.setCurrentDatabase("dist_db");

        QueryResult update = coordinator.execute(
                "UPDATE products SET price = 50.0 WHERE name = 'Widget'");
        assertThat(update.isSuccess())
                .describedAs("Distributed UPDATE failed: %s", update.getMessage()).isTrue();

        QueryResult verify = coordinator.execute(
                "SELECT name, price FROM products WHERE name = 'Widget'");
        assertThat(verify.isSuccess()).isTrue();
        assertThat(verify.getTotalRows()).isEqualTo(1);
        assertThat(verify.getBatches().get(0).getColumn(1).getDouble(0)).isEqualTo(50.0);

        QueryResult delete = coordinator.execute("DELETE FROM products WHERE id = 8");
        assertThat(delete.isSuccess())
                .describedAs("Distributed DELETE failed: %s", delete.getMessage()).isTrue();

        QueryResult afterDelete = coordinator.execute("SELECT * FROM products");
        assertThat(afterDelete.isSuccess()).isTrue();
        assertThat(afterDelete.getTotalRows()).isEqualTo(7);
    }

    @Test
    @Order(49)
    void multiBeCleanup() {
        coordinator.setCurrentDatabase("dist_db");
        coordinator.execute("DROP TABLE products");
        coordinator.execute("DROP DATABASE dist_db");
    }

    // ---------- Compaction Tests ----------

    @Test
    @Order(50)
    void compactionSetup() {
        coordinator.execute("CREATE DATABASE compact_db");
        coordinator.setCurrentDatabase("compact_db");
        QueryResult result = coordinator.execute(
                "CREATE TABLE compact_tbl (" +
                "  id INT NOT NULL," +
                "  val VARCHAR(50)" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 1"
        );
        assertThat(result.isSuccess()).describedAs("Create compact_tbl failed: %s", result.getMessage()).isTrue();
    }

    @Test
    @Order(51)
    void compactionInsertMultipleBatches() {
        coordinator.setCurrentDatabase("compact_db");
        for (int batch = 0; batch < 6; batch++) {
            int base = batch * 3 + 1;
            QueryResult result = coordinator.execute(
                    "INSERT INTO compact_tbl (id, val) VALUES " +
                    "(" + base + ", 'row" + base + "')," +
                    "(" + (base + 1) + ", 'row" + (base + 1) + "')," +
                    "(" + (base + 2) + ", 'row" + (base + 2) + "')"
            );
            assertThat(result.isSuccess())
                    .describedAs("Insert batch %d failed: %s", batch, result.getMessage()).isTrue();
        }

        QueryResult selectBefore = coordinator.execute("SELECT * FROM compact_tbl");
        assertThat(selectBefore.isSuccess()).isTrue();
        assertThat(selectBefore.getTotalRows()).isEqualTo(18);
    }

    @Test
    @Order(52)
    void compactionTriggerAndVerify() throws Exception {
        coordinator.setCurrentDatabase("compact_db");

        TabletManager tm1 = beServer1.getTabletManager();
        TabletManager tm2 = beServer2.getTabletManager();

        CompactionManager cm1 = new CompactionManager(tm1);
        CompactionManager cm2 = new CompactionManager(tm2);

        Set<Long> tabletIds1 = tm1.getTabletIds();
        Set<Long> tabletIds2 = tm2.getTabletIds();

        int totalBefore = 0;
        for (long tid : tabletIds1) {
            int visibleCount = 0;
            for (Rowset rs : tm1.getAllRowsets(tid)) {
                if (rs.getState() == Rowset.State.VISIBLE) visibleCount++;
            }
            totalBefore += visibleCount;
        }
        for (long tid : tabletIds2) {
            int visibleCount = 0;
            for (Rowset rs : tm2.getAllRowsets(tid)) {
                if (rs.getState() == Rowset.State.VISIBLE) visibleCount++;
            }
            totalBefore += visibleCount;
        }

        for (long tid : tabletIds1) cm1.doCumulativeCompaction(tid);
        for (long tid : tabletIds2) cm2.doCumulativeCompaction(tid);

        int totalAfter = 0;
        for (long tid : tabletIds1) {
            int visibleCount = 0;
            for (Rowset rs : tm1.getAllRowsets(tid)) {
                if (rs.getState() == Rowset.State.VISIBLE) visibleCount++;
            }
            totalAfter += visibleCount;
        }
        for (long tid : tabletIds2) {
            int visibleCount = 0;
            for (Rowset rs : tm2.getAllRowsets(tid)) {
                if (rs.getState() == Rowset.State.VISIBLE) visibleCount++;
            }
            totalAfter += visibleCount;
        }

        assertThat(totalAfter).isLessThan(totalBefore);

        QueryResult selectAfter = coordinator.execute("SELECT * FROM compact_tbl");
        assertThat(selectAfter.isSuccess())
                .describedAs("Select after compaction failed: %s", selectAfter.getMessage()).isTrue();
        assertThat(selectAfter.getTotalRows()).isEqualTo(18);
    }

    @Test
    @Order(53)
    void compactionCleanup() {
        coordinator.setCurrentDatabase("compact_db");
        coordinator.execute("DROP TABLE compact_tbl");
        coordinator.execute("DROP DATABASE compact_db");
    }

    // ---------- Bloom Filter Predicate Pushdown Tests ----------

    @Test
    @Order(54)
    void testBloomFilterPushdown() {
        coordinator.execute("CREATE DATABASE bloom_db");
        coordinator.setCurrentDatabase("bloom_db");

        QueryResult createResult = coordinator.execute(
                "CREATE TABLE bloom_tbl (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(100)," +
                "  score DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );
        assertThat(createResult.isSuccess())
                .describedAs("Create bloom_tbl failed: %s", createResult.getMessage()).isTrue();

        QueryResult insert = coordinator.execute(
                "INSERT INTO bloom_tbl (id, name, score) VALUES " +
                "(1, 'Alice', 95.5)," +
                "(2, 'Bob', 87.0)," +
                "(3, 'Charlie', 92.3)," +
                "(4, 'Diana', 78.5)," +
                "(5, 'Eve', 99.0)"
        );
        assertThat(insert.isSuccess()).describedAs("Insert failed: %s", insert.getMessage()).isTrue();

        QueryResult eqResult = coordinator.execute(
                "SELECT * FROM bloom_tbl WHERE name = 'Alice'");
        assertThat(eqResult.isSuccess())
                .describedAs("EQ filter failed: %s", eqResult.getMessage()).isTrue();
        assertThat(eqResult.getTotalRows()).isEqualTo(1);
        assertThat(eqResult.getBatches().get(0).getColumn(1).getString(0)).isEqualTo("Alice");

        QueryResult rangeResult = coordinator.execute(
                "SELECT * FROM bloom_tbl WHERE score > 90.0");
        assertThat(rangeResult.isSuccess())
                .describedAs("Range filter failed: %s", rangeResult.getMessage()).isTrue();
        assertThat(rangeResult.getTotalRows()).isEqualTo(3);

        QueryResult intFilterResult = coordinator.execute(
                "SELECT * FROM bloom_tbl WHERE id >= 2");
        assertThat(intFilterResult.isSuccess())
                .describedAs("INT GE filter failed: %s", intFilterResult.getMessage()).isTrue();
        assertThat(intFilterResult.getTotalRows()).isEqualTo(4);

        coordinator.execute("DROP TABLE bloom_tbl");
        coordinator.execute("DROP DATABASE bloom_db");
    }

    // ---------- ClusterBalancer Tests ----------

    @Test
    @Order(55)
    void testClusterBalancer() {
        coordinator.execute("CREATE DATABASE balance_db");
        coordinator.setCurrentDatabase("balance_db");

        QueryResult createResult = coordinator.execute(
                "CREATE TABLE balance_tbl (" +
                "  id INT NOT NULL," +
                "  data VARCHAR(50)" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );
        assertThat(createResult.isSuccess())
                .describedAs("Create balance_tbl failed: %s", createResult.getMessage()).isTrue();

        QueryResult insert = coordinator.execute(
                "INSERT INTO balance_tbl (id, data) VALUES " +
                "(1, 'test1'), (2, 'test2'), (3, 'test3')"
        );
        assertThat(insert.isSuccess()).describedAs("Insert failed: %s", insert.getMessage()).isTrue();

        Collection<Backend> backends = feServer.getCatalog().getAliveBackends();
        assertThat(backends).hasSizeGreaterThanOrEqualTo(2);

        TabletScheduler tabletSched = new TabletScheduler(feServer.getCatalog(), feServer.getBeClient());
        ClusterBalancer balancer = new ClusterBalancer(feServer.getCatalog(), tabletSched);
        balancer.balance();

        QueryResult verify = coordinator.execute("SELECT * FROM balance_tbl");
        assertThat(verify.isSuccess())
                .describedAs("Select after balance failed: %s", verify.getMessage()).isTrue();
        assertThat(verify.getTotalRows()).isEqualTo(3);

        coordinator.execute("DROP TABLE balance_tbl");
        coordinator.execute("DROP DATABASE balance_db");
    }

    // ---------- Phase 5: Compound Predicate Tests ----------

    @Test
    @Order(56)
    void testCompoundPredicateAnd() {
        coordinator.execute("CREATE DATABASE pred_db");
        coordinator.setCurrentDatabase("pred_db");

        coordinator.execute(
                "CREATE TABLE scores (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(50)," +
                "  score DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO scores (id, name, score) VALUES " +
                "(1, 'Alice', 95.0)," +
                "(2, 'Bob', 87.0)," +
                "(3, 'Charlie', 92.0)," +
                "(4, 'Diana', 78.0)"
        );

        QueryResult result = coordinator.execute(
                "SELECT * FROM scores WHERE id >= 2 AND score < 95.0");
        assertThat(result.isSuccess())
                .describedAs("AND predicate failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);

        for (ColumnBatch batch : result.getBatches()) {
            for (int i = 0; i < batch.getRowCount(); i++) {
                assertThat(batch.getColumn(0).getInt(i)).isGreaterThanOrEqualTo(2);
                assertThat(batch.getColumn(2).getDouble(i)).isLessThan(95.0);
            }
        }
    }

    @Test
    @Order(57)
    void testCompoundPredicateOr() {
        coordinator.setCurrentDatabase("pred_db");

        QueryResult result = coordinator.execute(
                "SELECT * FROM scores WHERE id = 1 OR id = 3");
        assertThat(result.isSuccess())
                .describedAs("OR predicate failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(2);

        coordinator.execute("DROP TABLE scores");
        coordinator.execute("DROP DATABASE pred_db");
    }

    // ---------- Phase 5: Pipeline Execution Engine Tests ----------

    @Test
    @Order(58)
    void testPipelineScanQuery() {
        coordinator.execute("CREATE DATABASE pipeline_db");
        coordinator.setCurrentDatabase("pipeline_db");

        coordinator.execute(
                "CREATE TABLE pipeline_tbl (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(50)," +
                "  value DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO pipeline_tbl (id, name, value) VALUES " +
                "(1, 'a', 10.0), (2, 'b', 20.0), (3, 'c', 30.0)," +
                "(4, 'd', 40.0), (5, 'e', 50.0)"
        );

        QueryResult selectAll = coordinator.execute("SELECT * FROM pipeline_tbl");
        assertThat(selectAll.isSuccess())
                .describedAs("Pipeline scan failed: %s", selectAll.getMessage()).isTrue();
        assertThat(selectAll.getTotalRows()).isEqualTo(5);

        QueryResult filtered = coordinator.execute(
                "SELECT id, value FROM pipeline_tbl WHERE value > 25.0");
        assertThat(filtered.isSuccess())
                .describedAs("Pipeline filtered scan failed: %s", filtered.getMessage()).isTrue();
        assertThat(filtered.getTotalRows()).isEqualTo(3);
    }

    @Test
    @Order(59)
    void testPipelineAggQuery() {
        coordinator.setCurrentDatabase("pipeline_db");

        QueryResult countResult = coordinator.execute(
                "SELECT COUNT(*) FROM pipeline_tbl");
        assertThat(countResult.isSuccess())
                .describedAs("Pipeline COUNT failed: %s", countResult.getMessage()).isTrue();
        assertThat(countResult.getTotalRows()).isEqualTo(1);
        assertThat(countResult.getBatches().get(0).getColumn(0).getLong(0)).isEqualTo(5);

        QueryResult sumResult = coordinator.execute(
                "SELECT SUM(value) FROM pipeline_tbl");
        assertThat(sumResult.isSuccess())
                .describedAs("Pipeline SUM failed: %s", sumResult.getMessage()).isTrue();
        assertThat(sumResult.getTotalRows()).isEqualTo(1);
        assertThat(sumResult.getBatches().get(0).getColumn(0).getDouble(0)).isEqualTo(150.0);
    }

    @Test
    @Order(60)
    void testPipelineSortLimit() {
        coordinator.setCurrentDatabase("pipeline_db");

        QueryResult result = coordinator.execute(
                "SELECT id, value FROM pipeline_tbl ORDER BY value DESC LIMIT 3");
        assertThat(result.isSuccess())
                .describedAs("Pipeline sort+limit failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);

        ColumnBatch batch = result.getBatches().get(0);
        ColumnVector valueCol = batch.getColumn(1);
        assertThat(valueCol.getDouble(0)).isGreaterThanOrEqualTo(valueCol.getDouble(1));
        assertThat(valueCol.getDouble(1)).isGreaterThanOrEqualTo(valueCol.getDouble(2));

        coordinator.execute("DROP TABLE pipeline_tbl");
        coordinator.execute("DROP DATABASE pipeline_db");
    }

    // ---------- Phase 5: ExchangeBuffer Infrastructure Test ----------

    @Test
    @Order(61)
    void testExchangeBufferInfrastructure() {
        ExchangeBuffer buffer = beServer1.getExchangeBuffer();
        assertThat(buffer).isNotNull();

        String queryId = "test-exchange-001";
        int fragmentId = 0;

        buffer.registerReceiver(queryId, fragmentId, 1);

        TableSchema schema = TableSchema.builder()
                .addColumn("id", DataType.INT)
                .addColumn("val", DataType.DOUBLE)
                .build();

        ColumnVector idVec = VectorFactory.create(DataType.INT, 2);
        idVec.appendInt(1);
        idVec.appendInt(2);
        ColumnVector valVec = VectorFactory.create(DataType.DOUBLE, 2);
        valVec.appendDouble(10.0);
        valVec.appendDouble(20.0);
        ColumnBatch batch = new ColumnBatch(schema,
                new ColumnVector[]{idVec, valVec}, 2);

        buffer.addBatch(queryId, fragmentId, 0, batch);
        buffer.signalEos(queryId, fragmentId, 0);

        ColumnBatch received = buffer.poll(queryId, fragmentId, 1000);
        assertThat(received).isNotNull();
        assertThat(received.getRowCount()).isEqualTo(2);
        assertThat(received.getColumn(0).getInt(0)).isEqualTo(1);
        assertThat(received.getColumn(1).getDouble(1)).isEqualTo(20.0);

        assertThat(buffer.isFinished(queryId, fragmentId)).isTrue();

        buffer.removeBuffer(queryId, fragmentId);
    }

    // ---------- Phase 5: Distributed Aggregation via Exchange ----------

    @Test
    @Order(62)
    void testDistributedAggViaExchange() {
        coordinator.execute("CREATE DATABASE exchange_db");
        coordinator.setCurrentDatabase("exchange_db");

        coordinator.execute(
                "CREATE TABLE exchange_tbl (" +
                "  id INT NOT NULL," +
                "  category VARCHAR(20)," +
                "  amount DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO exchange_tbl (id, category, amount) VALUES " +
                "(1, 'A', 100.0), (2, 'B', 200.0), (3, 'A', 150.0)," +
                "(4, 'B', 250.0), (5, 'A', 50.0), (6, 'C', 300.0)"
        );

        QueryResult countResult = coordinator.execute(
                "SELECT COUNT(*) FROM exchange_tbl");
        assertThat(countResult.isSuccess())
                .describedAs("Exchange COUNT failed: %s", countResult.getMessage()).isTrue();
        assertThat(countResult.getTotalRows()).isEqualTo(1);
        assertThat(countResult.getBatches().get(0).getColumn(0).getLong(0)).isEqualTo(6);

        QueryResult sumResult = coordinator.execute(
                "SELECT SUM(amount) FROM exchange_tbl");
        assertThat(sumResult.isSuccess())
                .describedAs("Exchange SUM failed: %s", sumResult.getMessage()).isTrue();
        assertThat(sumResult.getTotalRows()).isEqualTo(1);
        assertThat(sumResult.getBatches().get(0).getColumn(0).getDouble(0)).isEqualTo(1050.0);

        QueryResult groupResult = coordinator.execute(
                "SELECT category, SUM(amount) FROM exchange_tbl GROUP BY category");
        assertThat(groupResult.isSuccess())
                .describedAs("Exchange GROUP BY failed: %s", groupResult.getMessage()).isTrue();
        assertThat(groupResult.getTotalRows()).isEqualTo(3);

        coordinator.execute("DROP TABLE exchange_tbl");
        coordinator.execute("DROP DATABASE exchange_db");
    }

    // ---------- Phase 6: MLFQ Concurrent Queries ----------

    @Test
    @Order(63)
    void testConcurrentQueries() throws Exception {
        coordinator.execute("CREATE DATABASE concurrent_db");
        coordinator.setCurrentDatabase("concurrent_db");

        coordinator.execute(
                "CREATE TABLE conc_tbl (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(50)," +
                "  value DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        StringBuilder sb = new StringBuilder("INSERT INTO conc_tbl (id, name, value) VALUES ");
        for (int i = 1; i <= 20; i++) {
            if (i > 1) sb.append(", ");
            sb.append("(").append(i).append(", 'item").append(i).append("', ").append(i * 10.0).append(")");
        }
        coordinator.execute(sb.toString());

        int numThreads = 4;
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(numThreads);
        java.util.concurrent.atomic.AtomicInteger successCount = new java.util.concurrent.atomic.AtomicInteger(0);
        java.util.concurrent.atomic.AtomicReference<String> firstError = new java.util.concurrent.atomic.AtomicReference<>();

        for (int t = 0; t < numThreads; t++) {
            final int threadId = t;
            new Thread(() -> {
                try {
                    QueryResult result = coordinator.execute("SELECT COUNT(*) FROM conc_tbl");
                    if (result.isSuccess() && result.getBatches().get(0).getColumn(0).getLong(0) == 20) {
                        successCount.incrementAndGet();
                    } else {
                        firstError.compareAndSet(null,
                                "Thread " + threadId + " got: " + (result.isSuccess() ? "wrong count" : result.getMessage()));
                    }
                } catch (Exception e) {
                    firstError.compareAndSet(null, "Thread " + threadId + ": " + e.getMessage());
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await(30, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(successCount.get())
                .describedAs("Concurrent queries failed: %s", firstError.get())
                .isEqualTo(numThreads);

        coordinator.execute("DROP TABLE conc_tbl");
        coordinator.execute("DROP DATABASE concurrent_db");
    }

    // ---------- Phase 6: ANALYZE TABLE ----------

    @Test
    @Order(64)
    void testAnalyzeTable() {
        coordinator.execute("CREATE DATABASE analyze_db");
        coordinator.setCurrentDatabase("analyze_db");

        coordinator.execute(
                "CREATE TABLE analyze_tbl (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(50)," +
                "  score DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO analyze_tbl (id, name, score) VALUES " +
                "(1, 'alice', 90.0), (2, 'bob', 85.0), (3, 'carol', 95.0)," +
                "(4, 'dave', 80.0), (5, 'eve', 88.0)"
        );

        QueryResult analyzeResult = coordinator.execute("ANALYZE TABLE analyze_tbl");
        assertThat(analyzeResult.isSuccess())
                .describedAs("ANALYZE failed: %s", analyzeResult.getMessage()).isTrue();
        assertThat(analyzeResult.getMessage()).contains("5 rows");

        coordinator.execute("DROP TABLE analyze_tbl");
        coordinator.execute("DROP DATABASE analyze_db");
    }

    // ---------- Phase 6: Join with Stats (CBO) ----------

    @Test
    @Order(65)
    void testJoinWithStats() {
        coordinator.execute("CREATE DATABASE cbo_db");
        coordinator.setCurrentDatabase("cbo_db");

        coordinator.execute(
                "CREATE TABLE orders (" +
                "  order_id INT NOT NULL," +
                "  customer_id INT," +
                "  amount DOUBLE" +
                ") DUPLICATE KEY (order_id) " +
                "DISTRIBUTED BY HASH(order_id) BUCKETS 2"
        );

        coordinator.execute(
                "CREATE TABLE customers (" +
                "  customer_id INT NOT NULL," +
                "  name VARCHAR(50)" +
                ") DUPLICATE KEY (customer_id) " +
                "DISTRIBUTED BY HASH(customer_id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO customers (customer_id, name) VALUES " +
                "(1, 'Alice'), (2, 'Bob'), (3, 'Carol')"
        );

        coordinator.execute(
                "INSERT INTO orders (order_id, customer_id, amount) VALUES " +
                "(101, 1, 100.0), (102, 2, 200.0), (103, 1, 150.0)," +
                "(104, 3, 300.0), (105, 2, 250.0)"
        );

        coordinator.execute("ANALYZE TABLE orders");
        coordinator.execute("ANALYZE TABLE customers");

        QueryResult joinResult = coordinator.execute(
                "SELECT customers.name, orders.amount FROM orders " +
                "JOIN customers ON orders.customer_id = customers.customer_id"
        );
        assertThat(joinResult.isSuccess())
                .describedAs("CBO join failed: %s", joinResult.getMessage()).isTrue();
        assertThat(joinResult.getTotalRows()).isEqualTo(5);

        coordinator.execute("DROP TABLE orders");
        coordinator.execute("DROP TABLE customers");
        coordinator.execute("DROP DATABASE cbo_db");
    }

    // ---------- Phase 6: Colocate Join ----------

    @Test
    @Order(66)
    void testColocateJoin() {
        coordinator.execute("CREATE DATABASE colocate_db");
        coordinator.setCurrentDatabase("colocate_db");

        coordinator.execute(
                "CREATE TABLE co_orders (" +
                "  order_id INT NOT NULL," +
                "  user_id INT," +
                "  total DOUBLE" +
                ") DUPLICATE KEY (order_id) " +
                "DISTRIBUTED BY HASH(user_id) BUCKETS 2 " +
                "PROPERTIES ('colocate_with' = 'test_group')"
        );

        coordinator.execute(
                "CREATE TABLE co_users (" +
                "  user_id INT NOT NULL," +
                "  username VARCHAR(50)" +
                ") DUPLICATE KEY (user_id) " +
                "DISTRIBUTED BY HASH(user_id) BUCKETS 2 " +
                "PROPERTIES ('colocate_with' = 'test_group')"
        );

        coordinator.execute(
                "INSERT INTO co_users (user_id, username) VALUES " +
                "(1, 'Alice'), (2, 'Bob'), (3, 'Carol')"
        );

        coordinator.execute(
                "INSERT INTO co_orders (order_id, user_id, total) VALUES " +
                "(1, 1, 50.0), (2, 2, 75.0), (3, 1, 100.0), (4, 3, 200.0)"
        );

        QueryResult joinResult = coordinator.execute(
                "SELECT co_users.username, co_orders.total FROM co_orders " +
                "JOIN co_users ON co_orders.user_id = co_users.user_id"
        );
        assertThat(joinResult.isSuccess())
                .describedAs("Colocate join failed: %s", joinResult.getMessage()).isTrue();
        assertThat(joinResult.getTotalRows()).isEqualTo(4);

        coordinator.execute("DROP TABLE co_orders");
        coordinator.execute("DROP TABLE co_users");
        coordinator.execute("DROP DATABASE colocate_db");
    }

    // ---------- Phase 7: Dynamic Partitioning ----------

    @Test
    @Order(67)
    void testDynamicPartition() {
        coordinator.execute("CREATE DATABASE dynpart_db");
        coordinator.setCurrentDatabase("dynpart_db");

        QueryResult createResult = coordinator.execute(
                "CREATE TABLE dynpart_tbl (" +
                "  id INT NOT NULL," +
                "  ts INT," +
                "  data VARCHAR(50)" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2 " +
                "PROPERTIES (" +
                "  'dynamic_partition.enable' = 'true'," +
                "  'dynamic_partition.time_unit' = 'DAY'," +
                "  'dynamic_partition.start' = '-3'," +
                "  'dynamic_partition.end' = '3'," +
                "  'dynamic_partition.prefix' = 'p'" +
                ")"
        );
        assertThat(createResult.isSuccess())
                .describedAs("Create dynpart_tbl failed: %s", createResult.getMessage()).isTrue();

        Table table = null;
        try {
            table = feServer.getCatalog().getDatabase("dynpart_db").getTable("dynpart_tbl");
        } catch (Exception e) {
            // skip
        }
        assertThat(table).isNotNull();

        DynamicPartitionProperty dynProp = table.getDynamicPartitionProperty();
        assertThat(dynProp).isNotNull();
        assertThat(dynProp.isEnabled()).isTrue();
        assertThat(dynProp.getTimeUnit()).isEqualTo("DAY");
        assertThat(dynProp.getStart()).isEqualTo(-3);
        assertThat(dynProp.getEnd()).isEqualTo(3);

        DynamicPartitionScheduler scheduler = new DynamicPartitionScheduler(
                feServer.getCatalog(), feServer.getBeClient());
        scheduler.executeTick();

        int partitionCount = table.getPartitions().size();
        assertThat(partitionCount).isGreaterThanOrEqualTo(1);

        coordinator.execute("DROP TABLE dynpart_tbl");
        coordinator.execute("DROP DATABASE dynpart_db");
    }

    // ---------- Phase 7: Late Materialization ----------

    @Test
    @Order(68)
    void testLateMaterialization() {
        coordinator.execute("CREATE DATABASE latemat_db");
        coordinator.setCurrentDatabase("latemat_db");

        coordinator.execute(
                "CREATE TABLE wide_tbl (" +
                "  id INT NOT NULL," +
                "  name VARCHAR(50)," +
                "  col_a DOUBLE," +
                "  col_b DOUBLE," +
                "  col_c DOUBLE," +
                "  col_d DOUBLE," +
                "  col_e DOUBLE," +
                "  col_f DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO wide_tbl (id, name, col_a, col_b, col_c, col_d, col_e, col_f) VALUES " +
                "(1, 'A', 10.0, 20.0, 30.0, 40.0, 50.0, 60.0)," +
                "(2, 'B', 11.0, 21.0, 31.0, 41.0, 51.0, 61.0)," +
                "(3, 'C', 12.0, 22.0, 32.0, 42.0, 52.0, 62.0)," +
                "(4, 'D', 13.0, 23.0, 33.0, 43.0, 53.0, 63.0)," +
                "(5, 'E', 14.0, 24.0, 34.0, 44.0, 54.0, 64.0)"
        );

        QueryResult result = coordinator.execute(
                "SELECT * FROM wide_tbl WHERE id > 2");
        assertThat(result.isSuccess())
                .describedAs("Late materialization query failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);
        assertThat(result.getSchema().getColumnCount()).isEqualTo(8);

        for (ColumnBatch batch : result.getBatches()) {
            for (int i = 0; i < batch.getRowCount(); i++) {
                assertThat(batch.getColumn(0).getInt(i)).isGreaterThan(2);
            }
        }

        coordinator.execute("DROP TABLE wide_tbl");
        coordinator.execute("DROP DATABASE latemat_db");
    }

    // ---------- Phase 7: Query Throttling ----------

    @Test
    @Order(69)
    void testQueryThrottling() {
        QueryThrottler throttler = new QueryThrottler(new ResourceGroup("test", 2, 0, 1));
        assertThat(throttler.acquire(100)).isTrue();
        assertThat(throttler.acquire(100)).isTrue();
        assertThat(throttler.getRunningQueries()).isEqualTo(2);

        assertThat(throttler.acquire(100)).isFalse();
        assertThat(throttler.getRejectedQueries()).isEqualTo(1);

        throttler.release();
        assertThat(throttler.getRunningQueries()).isEqualTo(1);

        assertThat(throttler.acquire(100)).isTrue();
        assertThat(throttler.getRunningQueries()).isEqualTo(2);

        throttler.release();
        throttler.release();

        coordinator.execute("CREATE DATABASE throttle_db");
        coordinator.setCurrentDatabase("throttle_db");

        QueryResult processResult = coordinator.execute("SHOW PROCESSLIST");
        assertThat(processResult.isSuccess())
                .describedAs("SHOW PROCESSLIST failed: %s", processResult.getMessage()).isTrue();
        assertThat(processResult.hasData()).isTrue();
        assertThat(processResult.getTotalRows()).isEqualTo(1);

        coordinator.execute("DROP DATABASE throttle_db");
    }

    // ---------- Phase 7: Materialized Views ----------

    @Test
    @Order(70)
    void testMaterializedView() {
        coordinator.execute("CREATE DATABASE mv_db");
        coordinator.setCurrentDatabase("mv_db");

        coordinator.execute(
                "CREATE TABLE mv_sales (" +
                "  id INT NOT NULL," +
                "  region VARCHAR(50)," +
                "  amount DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        coordinator.execute(
                "INSERT INTO mv_sales (id, region, amount) VALUES " +
                "(1, 'East', 100.0), (2, 'West', 200.0), (3, 'East', 150.0)," +
                "(4, 'West', 250.0), (5, 'East', 50.0), (6, 'North', 300.0)"
        );

        QueryResult createMvResult = coordinator.execute(
                "CREATE MATERIALIZED VIEW mv_region_sum AS " +
                "SELECT region, SUM(amount) AS total FROM mv_sales GROUP BY region"
        );
        assertThat(createMvResult.isSuccess())
                .describedAs("CREATE MV failed: %s", createMvResult.getMessage()).isTrue();

        Table baseTable = null;
        try {
            baseTable = feServer.getCatalog().getDatabase("mv_db").getTable("mv_sales");
        } catch (Exception e) {
            // skip
        }
        assertThat(baseTable).isNotNull();
        assertThat(baseTable.getMaterializedViews()).hasSize(1);
        assertThat(baseTable.getMaterializedView("mv_region_sum")).isNotNull();

        QueryResult baseResult = coordinator.execute(
                "SELECT region, SUM(amount) FROM mv_sales GROUP BY region");
        assertThat(baseResult.isSuccess())
                .describedAs("Base table agg query failed: %s", baseResult.getMessage()).isTrue();
        assertThat(baseResult.getTotalRows()).isEqualTo(3);

        QueryResult dropMvResult = coordinator.execute(
                "DROP MATERIALIZED VIEW mv_region_sum ON mv_sales"
        );
        assertThat(dropMvResult.isSuccess())
                .describedAs("DROP MV failed: %s", dropMvResult.getMessage()).isTrue();
        assertThat(baseTable.getMaterializedViews()).isEmpty();

        coordinator.execute("DROP TABLE mv_sales");
        coordinator.execute("DROP DATABASE mv_db");
    }

    // ---------- Phase 7: Spill to Disk (Unit-level integration) ----------

    @Test
    @Order(71)
    void testSpillToDisk() throws Exception {
        coordinator.execute("CREATE DATABASE spill_db");
        coordinator.setCurrentDatabase("spill_db");

        coordinator.execute(
                "CREATE TABLE spill_tbl (" +
                "  id INT NOT NULL," +
                "  category VARCHAR(50)," +
                "  value DOUBLE" +
                ") DUPLICATE KEY (id) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2"
        );

        StringBuilder insertSb = new StringBuilder("INSERT INTO spill_tbl (id, category, value) VALUES ");
        for (int i = 1; i <= 50; i++) {
            if (i > 1) insertSb.append(", ");
            String cat = (i % 3 == 0) ? "A" : (i % 3 == 1) ? "B" : "C";
            insertSb.append("(").append(i).append(", '").append(cat).append("', ").append(i * 1.5).append(")");
        }
        QueryResult insertResult = coordinator.execute(insertSb.toString());
        assertThat(insertResult.isSuccess())
                .describedAs("Insert for spill test failed: %s", insertResult.getMessage()).isTrue();

        QueryResult aggResult = coordinator.execute(
                "SELECT category, SUM(value) FROM spill_tbl GROUP BY category");
        assertThat(aggResult.isSuccess())
                .describedAs("Aggregation failed: %s", aggResult.getMessage()).isTrue();
        assertThat(aggResult.getTotalRows()).isEqualTo(3);

        QueryResult sortResult = coordinator.execute(
                "SELECT id, value FROM spill_tbl ORDER BY value DESC LIMIT 10");
        assertThat(sortResult.isSuccess())
                .describedAs("Sort failed: %s", sortResult.getMessage()).isTrue();
        assertThat(sortResult.getTotalRows()).isEqualTo(10);

        ColumnBatch sortBatch = sortResult.getBatches().get(0);
        for (int i = 0; i < sortBatch.getRowCount() - 1; i++) {
            assertThat(sortBatch.getColumn(1).getDouble(i))
                    .isGreaterThanOrEqualTo(sortBatch.getColumn(1).getDouble(i + 1));
        }

        io.github.xinfra.lab.adb.be.execution.pipeline.SpillManager sm =
                new io.github.xinfra.lab.adb.be.execution.pipeline.SpillManager(
                        tempDir.getAbsolutePath(), "spill_test_001");

        TableSchema spillSchema = TableSchema.builder()
                .addColumn("k", DataType.INT)
                .addColumn("v", DataType.VARCHAR)
                .build();
        ColumnVector kVec = VectorFactory.create(DataType.INT, 3);
        ColumnVector vVec = VectorFactory.create(DataType.VARCHAR, 3);
        kVec.appendInt(1); vVec.appendString("hello");
        kVec.appendInt(2); vVec.appendString("world");
        kVec.appendInt(3); vVec.appendString("test");
        ColumnBatch spillBatch = new ColumnBatch(spillSchema,
                new ColumnVector[]{kVec, vVec}, 3);

        String spillFile = sm.createSpillFile("test");
        sm.spillBatches(spillFile, spillSchema, java.util.Collections.singletonList(spillBatch));

        java.util.List<ColumnBatch> readBack = sm.readSpillFile(spillFile, spillSchema);
        assertThat(readBack).isNotEmpty();

        int totalRows = 0;
        for (ColumnBatch rb : readBack) totalRows += rb.getRowCount();
        assertThat(totalRows).isEqualTo(3);

        sm.cleanup();
        assertThat(new java.io.File(sm.getSpillDir()).exists()).isFalse();

        coordinator.execute("DROP TABLE spill_tbl");
        coordinator.execute("DROP DATABASE spill_db");
    }

    @Test
    @Order(72)
    void testStreamLoad() throws Exception {
        coordinator.execute("CREATE DATABASE stream_db");
        coordinator.execute("USE stream_db");
        coordinator.execute("CREATE TABLE stream_tbl (id INT, name VARCHAR(100), score DOUBLE) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2");

        // Write a tab-delimited CSV file
        File csvFile = new File(tempDir, "stream_test.csv");
        try (PrintWriter pw = new PrintWriter(new FileWriter(csvFile))) {
            for (int i = 1; i <= 20; i++) {
                pw.println(i + "\t" + "user_" + i + "\t" + (50.0 + i * 2.5));
            }
        }

        QueryResult loadResult = coordinator.execute(
                "LOAD DATA INFILE '" + csvFile.getAbsolutePath() + "' INTO TABLE stream_tbl");
        assertThat(loadResult.isSuccess())
                .describedAs("Stream load failed: %s", loadResult.getMessage()).isTrue();
        assertThat(loadResult.getMessage()).contains("20 rows");

        QueryResult countResult = coordinator.execute("SELECT COUNT(*) FROM stream_tbl");
        assertThat(countResult.isSuccess())
                .describedAs("Count failed: %s", countResult.getMessage()).isTrue();
        ColumnBatch countBatch = countResult.getBatches().get(0);
        assertThat(countBatch.getColumn(0).getLong(0)).isEqualTo(20);

        QueryResult selectResult = coordinator.execute(
                "SELECT id, name, score FROM stream_tbl WHERE id = 1");
        assertThat(selectResult.isSuccess())
                .describedAs("Select failed: %s", selectResult.getMessage()).isTrue();
        assertThat(selectResult.getTotalRows()).isEqualTo(1);
        ColumnBatch selBatch = selectResult.getBatches().get(0);
        assertThat(selBatch.getColumn(0).getInt(0)).isEqualTo(1);
        assertThat(selBatch.getColumn(1).getString(0)).isEqualTo("user_1");
        assertThat(selBatch.getColumn(2).getDouble(0)).isEqualTo(52.5);

        // Test with pipe delimiter
        File pipeFile = new File(tempDir, "stream_pipe.csv");
        try (PrintWriter pw = new PrintWriter(new FileWriter(pipeFile))) {
            pw.println("100|pipe_user|99.9");
            pw.println("101|pipe_user2|88.8");
        }

        coordinator.execute("CREATE TABLE stream_pipe_tbl (id INT, name VARCHAR(100), score DOUBLE) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2");

        QueryResult pipeResult = coordinator.execute(
                "LOAD DATA INFILE '" + pipeFile.getAbsolutePath() +
                        "' INTO TABLE stream_pipe_tbl COLUMNS TERMINATED BY '|'");
        assertThat(pipeResult.isSuccess())
                .describedAs("Pipe load failed: %s", pipeResult.getMessage()).isTrue();
        assertThat(pipeResult.getMessage()).contains("2 rows");

        QueryResult pipeSelect = coordinator.execute(
                "SELECT id, name FROM stream_pipe_tbl WHERE id = 100");
        assertThat(pipeSelect.isSuccess())
                .describedAs("Pipe select failed: %s", pipeSelect.getMessage()).isTrue();
        assertThat(pipeSelect.getTotalRows()).isEqualTo(1);
        assertThat(pipeSelect.getBatches().get(0).getColumn(1).getString(0)).isEqualTo("pipe_user");

        coordinator.execute("DROP TABLE stream_tbl");
        coordinator.execute("DROP TABLE stream_pipe_tbl");
        coordinator.execute("DROP DATABASE stream_db");
    }

    @Test
    @Order(73)
    void testDictionaryEncoding() {
        coordinator.execute("CREATE DATABASE dict_db");
        coordinator.execute("USE dict_db");
        coordinator.execute("CREATE TABLE dict_tbl (id INT, category VARCHAR(50), amount DOUBLE) " +
                "DISTRIBUTED BY HASH(id) BUCKETS 2 " +
                "PROPERTIES ('dictionary_columns' = 'category')");

        StringBuilder sb = new StringBuilder();
        String[] categories = {"electronics", "clothing", "food"};
        for (int i = 1; i <= 15; i++) {
            sb.append("INSERT INTO dict_tbl VALUES (")
                    .append(i).append(", '")
                    .append(categories[i % 3]).append("', ")
                    .append(i * 10.5).append(")");
            QueryResult insertResult = coordinator.execute(sb.toString());
            assertThat(insertResult.isSuccess())
                    .describedAs("Insert %d failed: %s", i, insertResult.getMessage()).isTrue();
            sb.setLength(0);
        }

        QueryResult countResult = coordinator.execute("SELECT COUNT(*) FROM dict_tbl");
        assertThat(countResult.isSuccess())
                .describedAs("Count failed: %s", countResult.getMessage()).isTrue();
        ColumnBatch countBatch = countResult.getBatches().get(0);
        assertThat(countBatch.getColumn(0).getLong(0)).isEqualTo(15);

        QueryResult catResult = coordinator.execute(
                "SELECT id, category, amount FROM dict_tbl WHERE category = 'electronics'");
        assertThat(catResult.isSuccess())
                .describedAs("Category filter failed: %s", catResult.getMessage()).isTrue();
        assertThat(catResult.getTotalRows()).isEqualTo(5);
        for (ColumnBatch batch : catResult.getBatches()) {
            for (int i = 0; i < batch.getRowCount(); i++) {
                assertThat(batch.getColumn(1).getString(i)).isEqualTo("electronics");
            }
        }

        QueryResult aggResult = coordinator.execute(
                "SELECT COUNT(*), SUM(amount) FROM dict_tbl");
        assertThat(aggResult.isSuccess())
                .describedAs("Agg failed: %s", aggResult.getMessage()).isTrue();
        ColumnBatch aggBatch = aggResult.getBatches().get(0);
        assertThat(aggBatch.getColumn(0).getLong(0)).isEqualTo(15);

        coordinator.execute("DROP TABLE dict_tbl");
        coordinator.execute("DROP DATABASE dict_db");
    }

    @Test
    @Order(74)
    void testTopNOperator() {
        coordinator.execute("CREATE DATABASE topn_db");
        coordinator.execute("USE topn_db");
        coordinator.execute("CREATE TABLE topn_tbl (id INT, value INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2");

        for (int i = 1; i <= 50; i++) {
            QueryResult ins = coordinator.execute(
                    "INSERT INTO topn_tbl VALUES (" + i + ", " + (i * 7 % 100) + ", 'item_" + i + "')");
            assertThat(ins.isSuccess()).describedAs("Insert %d failed: %s", i, ins.getMessage()).isTrue();
        }

        QueryResult topResult = coordinator.execute(
                "SELECT id, value FROM topn_tbl ORDER BY value DESC LIMIT 5");
        assertThat(topResult.isSuccess())
                .describedAs("TopN query failed: %s", topResult.getMessage()).isTrue();
        assertThat(topResult.getTotalRows()).isEqualTo(5);

        long prevValue = Long.MAX_VALUE;
        for (ColumnBatch batch : topResult.getBatches()) {
            for (int i = 0; i < batch.getRowCount(); i++) {
                long val = batch.getColumn(1).getInt(i);
                assertThat(val).isLessThanOrEqualTo(prevValue);
                prevValue = val;
            }
        }

        QueryResult offsetResult = coordinator.execute(
                "SELECT id, value FROM topn_tbl ORDER BY value ASC LIMIT 3 OFFSET 2");
        assertThat(offsetResult.isSuccess())
                .describedAs("TopN offset failed: %s", offsetResult.getMessage()).isTrue();
        assertThat(offsetResult.getTotalRows()).isEqualTo(3);

        coordinator.execute("DROP TABLE topn_tbl");
        coordinator.execute("DROP DATABASE topn_db");
    }

    @Test
    @Order(75)
    void testUniqueKeyTable() {
        coordinator.execute("CREATE DATABASE unique_db");
        coordinator.execute("USE unique_db");
        coordinator.execute("CREATE TABLE unique_tbl (id INT, name VARCHAR(64), score INT) "
                + "UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO unique_tbl VALUES (1, 'Alice', 80)");
        coordinator.execute("INSERT INTO unique_tbl VALUES (2, 'Bob', 90)");
        coordinator.execute("INSERT INTO unique_tbl VALUES (1, 'Alice_v2', 95)");
        coordinator.execute("INSERT INTO unique_tbl VALUES (3, 'Carol', 70)");
        coordinator.execute("INSERT INTO unique_tbl VALUES (2, 'Bob_v2', 85)");

        QueryResult selResult = coordinator.execute("SELECT id, name, score FROM unique_tbl ORDER BY id ASC LIMIT 10");
        assertThat(selResult.isSuccess())
                .describedAs("Unique key select failed: %s", selResult.getMessage()).isTrue();
        assertThat(selResult.getTotalRows()).isEqualTo(3);

        QueryResult countResult = coordinator.execute("SELECT COUNT(*) FROM unique_tbl");
        assertThat(countResult.isSuccess())
                .describedAs("Count failed: %s", countResult.getMessage()).isTrue();
        assertThat(countResult.getBatches().get(0).getColumn(0).getLong(0)).isEqualTo(3);

        coordinator.execute("DROP TABLE unique_tbl");
        coordinator.execute("DROP DATABASE unique_db");
    }

    @Test
    @Order(76)
    void testRangePartition() {
        coordinator.execute("CREATE DATABASE range_db");
        coordinator.execute("USE range_db");
        QueryResult createResult = coordinator.execute("CREATE TABLE range_tbl (dt INT, id INT, value VARCHAR(32)) "
                + "DUPLICATE KEY(dt) "
                + "PARTITION BY RANGE(dt) ("
                + "  PARTITION p1 VALUES LESS THAN (100),"
                + "  PARTITION p2 VALUES LESS THAN (200),"
                + "  PARTITION p3 VALUES LESS THAN MAXVALUE"
                + ") "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1");
        assertThat(createResult.isSuccess())
                .describedAs("Create table failed: %s", createResult.getMessage()).isTrue();

        for (int i = 0; i < 30; i++) {
            int dt = i * 10;
            QueryResult ins = coordinator.execute(
                    "INSERT INTO range_tbl VALUES (" + dt + ", " + i + ", 'val_" + i + "')");
            assertThat(ins.isSuccess()).describedAs("Insert dt=%d failed: %s", dt, ins.getMessage()).isTrue();
        }

        QueryResult allResult = coordinator.execute("SELECT COUNT(*) FROM range_tbl");
        assertThat(allResult.isSuccess())
                .describedAs("Count all failed: %s", allResult.getMessage()).isTrue();
        assertThat(allResult.getBatches().get(0).getColumn(0).getLong(0)).isEqualTo(30);

        QueryResult p1Result = coordinator.execute(
                "SELECT id, dt FROM range_tbl WHERE dt < 100");
        assertThat(p1Result.isSuccess())
                .describedAs("P1 filter failed: %s", p1Result.getMessage()).isTrue();
        assertThat(p1Result.getTotalRows()).isEqualTo(10);
        for (ColumnBatch batch : p1Result.getBatches()) {
            for (int i = 0; i < batch.getRowCount(); i++) {
                assertThat(batch.getColumn(1).getInt(i)).isLessThan(100);
            }
        }

        QueryResult p2Result = coordinator.execute(
                "SELECT id, dt FROM range_tbl WHERE dt >= 100 AND dt < 200");
        assertThat(p2Result.isSuccess())
                .describedAs("P2 filter failed: %s", p2Result.getMessage()).isTrue();
        assertThat(p2Result.getTotalRows()).isEqualTo(10);

        coordinator.execute("DROP TABLE range_tbl");
        coordinator.execute("DROP DATABASE range_db");
    }

    @Test
    @Order(77)
    void testSelectDistinct() {
        coordinator.execute("CREATE DATABASE distinct_db");
        coordinator.execute("USE distinct_db");
        coordinator.execute("CREATE TABLE distinct_tbl (id INT, category VARCHAR(32), status VARCHAR(16)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO distinct_tbl VALUES (1, 'A', 'active')");
        coordinator.execute("INSERT INTO distinct_tbl VALUES (2, 'A', 'active')");
        coordinator.execute("INSERT INTO distinct_tbl VALUES (3, 'B', 'active')");
        coordinator.execute("INSERT INTO distinct_tbl VALUES (4, 'A', 'inactive')");
        coordinator.execute("INSERT INTO distinct_tbl VALUES (5, 'B', 'inactive')");
        coordinator.execute("INSERT INTO distinct_tbl VALUES (6, 'A', 'active')");

        QueryResult distinctCat = coordinator.execute(
                "SELECT DISTINCT category FROM distinct_tbl");
        assertThat(distinctCat.isSuccess())
                .describedAs("DISTINCT category failed: %s", distinctCat.getMessage()).isTrue();
        assertThat(distinctCat.getTotalRows()).isEqualTo(2);

        QueryResult distinctPair = coordinator.execute(
                "SELECT DISTINCT category, status FROM distinct_tbl");
        assertThat(distinctPair.isSuccess())
                .describedAs("DISTINCT pair failed: %s", distinctPair.getMessage()).isTrue();
        assertThat(distinctPair.getTotalRows()).isEqualTo(4);

        coordinator.execute("DROP TABLE distinct_tbl");
        coordinator.execute("DROP DATABASE distinct_db");
    }

    @Test
    @Order(78)
    void testUnionAll() {
        coordinator.execute("CREATE DATABASE union_db");
        coordinator.execute("USE union_db");
        coordinator.execute("CREATE TABLE union_t1 (id INT, name VARCHAR(32)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");
        coordinator.execute("CREATE TABLE union_t2 (id INT, name VARCHAR(32)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO union_t1 VALUES (1, 'Alice')");
        coordinator.execute("INSERT INTO union_t1 VALUES (2, 'Bob')");
        coordinator.execute("INSERT INTO union_t2 VALUES (3, 'Carol')");
        coordinator.execute("INSERT INTO union_t2 VALUES (4, 'Dave')");
        coordinator.execute("INSERT INTO union_t2 VALUES (5, 'Eve')");

        QueryResult unionResult = coordinator.execute(
                "SELECT id, name FROM union_t1 UNION ALL SELECT id, name FROM union_t2");
        assertThat(unionResult.isSuccess())
                .describedAs("UNION ALL failed: %s", unionResult.getMessage()).isTrue();
        assertThat(unionResult.getTotalRows()).isEqualTo(5);

        coordinator.execute("DROP TABLE union_t1");
        coordinator.execute("DROP TABLE union_t2");
        coordinator.execute("DROP DATABASE union_db");
    }

    @Test
    @Order(79)
    void testAlterTableAddColumn() {
        coordinator.execute("CREATE DATABASE alter_db");
        coordinator.execute("USE alter_db");
        coordinator.execute("CREATE TABLE alter_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO alter_tbl VALUES (1, 'Alice')");
        coordinator.execute("INSERT INTO alter_tbl VALUES (2, 'Bob')");

        QueryResult alterResult = coordinator.execute(
                "ALTER TABLE alter_tbl ADD COLUMN score INT");
        assertThat(alterResult.isSuccess())
                .describedAs("ALTER TABLE ADD COLUMN failed: %s", alterResult.getMessage()).isTrue();

        coordinator.execute("INSERT INTO alter_tbl (id, name, score) VALUES (3, 'Carol', 90)");

        QueryResult selectResult = coordinator.execute(
                "SELECT id, name FROM alter_tbl ORDER BY id");
        assertThat(selectResult.isSuccess())
                .describedAs("Select after alter failed: %s", selectResult.getMessage()).isTrue();
        assertThat(selectResult.getTotalRows()).isEqualTo(3);

        coordinator.execute("DROP TABLE alter_tbl");
        coordinator.execute("DROP DATABASE alter_db");
    }

    @Test
    @Order(80)
    void testAlterTableDropColumn() {
        coordinator.execute("CREATE DATABASE alterdrop_db");
        coordinator.execute("USE alterdrop_db");
        coordinator.execute("CREATE TABLE alterdrop_tbl (id INT, name VARCHAR(64), score INT) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO alterdrop_tbl VALUES (1, 'Alice', 85)");
        coordinator.execute("INSERT INTO alterdrop_tbl VALUES (2, 'Bob', 92)");

        QueryResult alterResult = coordinator.execute(
                "ALTER TABLE alterdrop_tbl DROP COLUMN score");
        assertThat(alterResult.isSuccess())
                .describedAs("ALTER TABLE DROP COLUMN failed: %s", alterResult.getMessage()).isTrue();

        QueryResult selectResult = coordinator.execute(
                "SELECT id, name FROM alterdrop_tbl ORDER BY id");
        assertThat(selectResult.isSuccess())
                .describedAs("Select after drop column failed: %s", selectResult.getMessage()).isTrue();
        assertThat(selectResult.getTotalRows()).isEqualTo(2);

        coordinator.execute("INSERT INTO alterdrop_tbl (id, name) VALUES (3, 'Carol')");
        QueryResult afterInsert = coordinator.execute(
                "SELECT id, name FROM alterdrop_tbl ORDER BY id");
        assertThat(afterInsert.isSuccess())
                .describedAs("Select after insert failed: %s", afterInsert.getMessage()).isTrue();
        assertThat(afterInsert.getTotalRows()).isEqualTo(3);

        coordinator.execute("DROP TABLE alterdrop_tbl");
        coordinator.execute("DROP DATABASE alterdrop_db");
    }

    @Test
    @Order(81)
    void testBetween() {
        coordinator.execute("CREATE DATABASE between_db");
        coordinator.execute("USE between_db");
        coordinator.execute("CREATE TABLE between_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        for (int i = 1; i <= 10; i++) {
            coordinator.execute("INSERT INTO between_tbl VALUES (" + i + ", 'name" + i + "')");
        }

        QueryResult result = coordinator.execute(
                "SELECT * FROM between_tbl WHERE id BETWEEN 3 AND 7 ORDER BY id");
        assertThat(result.isSuccess())
                .describedAs("BETWEEN query failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(5);

        QueryResult notResult = coordinator.execute(
                "SELECT * FROM between_tbl WHERE id NOT BETWEEN 3 AND 7 ORDER BY id");
        assertThat(notResult.isSuccess())
                .describedAs("NOT BETWEEN query failed: %s", notResult.getMessage()).isTrue();
        assertThat(notResult.getTotalRows()).isEqualTo(5);

        coordinator.execute("DROP TABLE between_tbl");
        coordinator.execute("DROP DATABASE between_db");
    }

    @Test
    @Order(82)
    void testInList() {
        coordinator.execute("CREATE DATABASE in_db");
        coordinator.execute("USE in_db");
        coordinator.execute("CREATE TABLE in_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO in_tbl VALUES (1, 'Alice')");
        coordinator.execute("INSERT INTO in_tbl VALUES (2, 'Bob')");
        coordinator.execute("INSERT INTO in_tbl VALUES (3, 'Carol')");
        coordinator.execute("INSERT INTO in_tbl VALUES (4, 'Dave')");
        coordinator.execute("INSERT INTO in_tbl VALUES (5, 'Eve')");

        QueryResult result = coordinator.execute(
                "SELECT * FROM in_tbl WHERE id IN (1, 3, 5) ORDER BY id");
        assertThat(result.isSuccess())
                .describedAs("IN query failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);

        QueryResult notResult = coordinator.execute(
                "SELECT * FROM in_tbl WHERE id NOT IN (1, 3, 5) ORDER BY id");
        assertThat(notResult.isSuccess())
                .describedAs("NOT IN query failed: %s", notResult.getMessage()).isTrue();
        assertThat(notResult.getTotalRows()).isEqualTo(2);

        QueryResult strResult = coordinator.execute(
                "SELECT * FROM in_tbl WHERE name IN ('Alice', 'Bob')");
        assertThat(strResult.isSuccess())
                .describedAs("String IN query failed: %s", strResult.getMessage()).isTrue();
        assertThat(strResult.getTotalRows()).isEqualTo(2);

        coordinator.execute("DROP TABLE in_tbl");
        coordinator.execute("DROP DATABASE in_db");
    }

    @Test
    @Order(83)
    void testLike() {
        coordinator.execute("CREATE DATABASE like_db");
        coordinator.execute("USE like_db");
        coordinator.execute("CREATE TABLE like_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO like_tbl VALUES (1, 'Alice')");
        coordinator.execute("INSERT INTO like_tbl VALUES (2, 'Andrew')");
        coordinator.execute("INSERT INTO like_tbl VALUES (3, 'Bob')");
        coordinator.execute("INSERT INTO like_tbl VALUES (4, 'Carol')");

        QueryResult result = coordinator.execute(
                "SELECT * FROM like_tbl WHERE name LIKE 'A%' ORDER BY id");
        assertThat(result.isSuccess())
                .describedAs("LIKE query failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(2);

        QueryResult endResult = coordinator.execute(
                "SELECT * FROM like_tbl WHERE name LIKE '%ol'");
        assertThat(endResult.isSuccess())
                .describedAs("LIKE suffix query failed: %s", endResult.getMessage()).isTrue();
        assertThat(endResult.getTotalRows()).isEqualTo(1);

        QueryResult notResult = coordinator.execute(
                "SELECT * FROM like_tbl WHERE name NOT LIKE 'A%' ORDER BY id");
        assertThat(notResult.isSuccess())
                .describedAs("NOT LIKE query failed: %s", notResult.getMessage()).isTrue();
        assertThat(notResult.getTotalRows()).isEqualTo(2);

        coordinator.execute("DROP TABLE like_tbl");
        coordinator.execute("DROP DATABASE like_db");
    }

    @Test
    @Order(84)
    void testCaseWhen() {
        coordinator.execute("CREATE DATABASE case_db");
        coordinator.execute("USE case_db");
        coordinator.execute("CREATE TABLE case_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO case_tbl VALUES (1, 'Alice')");
        coordinator.execute("INSERT INTO case_tbl VALUES (5, 'Bob')");
        coordinator.execute("INSERT INTO case_tbl VALUES (9, 'Carol')");

        QueryResult result = coordinator.execute(
                "SELECT id, CASE WHEN id < 3 THEN 'low' WHEN id < 7 THEN 'mid' ELSE 'high' END as label "
                + "FROM case_tbl ORDER BY id");
        assertThat(result.isSuccess())
                .describedAs("CASE WHEN query failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);
        assertThat(result.getSchema().getColumnCount()).isEqualTo(2);

        coordinator.execute("DROP TABLE case_tbl");
        coordinator.execute("DROP DATABASE case_db");
    }

    @Test
    @Order(85)
    void testCast() {
        coordinator.execute("CREATE DATABASE cast_db");
        coordinator.execute("USE cast_db");
        coordinator.execute("CREATE TABLE cast_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO cast_tbl VALUES (42, 'hello')");

        QueryResult result = coordinator.execute(
                "SELECT CAST(id AS VARCHAR) FROM cast_tbl");
        assertThat(result.isSuccess())
                .describedAs("CAST to VARCHAR failed: %s", result.getMessage()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);

        coordinator.execute("DROP TABLE cast_tbl");
        coordinator.execute("DROP DATABASE cast_db");
    }

    @Test
    @Order(86)
    void testExplain() {
        coordinator.execute("CREATE DATABASE explain_db");
        coordinator.execute("USE explain_db");
        coordinator.execute("CREATE TABLE explain_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        QueryResult result = coordinator.execute(
                "EXPLAIN SELECT * FROM explain_tbl WHERE id > 5");
        assertThat(result.isSuccess())
                .describedAs("EXPLAIN failed: %s", result.getMessage()).isTrue();
        assertThat(result.hasData()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);

        ColumnBatch batch = result.getBatches().get(0);
        String explain = batch.getColumn(0).getString(0);
        assertThat(explain).contains("SCAN");

        coordinator.execute("DROP TABLE explain_tbl");
        coordinator.execute("DROP DATABASE explain_db");
    }

    @Test
    @Order(87)
    void testDescribeTable() {
        coordinator.execute("CREATE DATABASE desc_db");
        coordinator.execute("USE desc_db");
        coordinator.execute("CREATE TABLE desc_tbl (id INT NOT NULL, name VARCHAR(64), score INT) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        QueryResult result = coordinator.execute("DESCRIBE desc_tbl");
        assertThat(result.isSuccess())
                .describedAs("DESCRIBE failed: %s", result.getMessage()).isTrue();
        assertThat(result.hasData()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(3);
        assertThat(result.getSchema().getColumnCount()).isEqualTo(5);

        ColumnBatch batch = result.getBatches().get(0);
        assertThat(batch.getColumn(0).getString(0)).isEqualTo("id");
        assertThat(batch.getColumn(1).getString(0)).containsIgnoringCase("INT");

        coordinator.execute("DROP TABLE desc_tbl");
        coordinator.execute("DROP DATABASE desc_db");
    }

    @Test
    @Order(88)
    void testShowCreateTable() {
        coordinator.execute("CREATE DATABASE showcreate_db");
        coordinator.execute("USE showcreate_db");
        coordinator.execute("CREATE TABLE showcreate_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        QueryResult result = coordinator.execute("SHOW CREATE TABLE showcreate_tbl");
        assertThat(result.isSuccess())
                .describedAs("SHOW CREATE TABLE failed: %s", result.getMessage()).isTrue();
        assertThat(result.hasData()).isTrue();
        assertThat(result.getTotalRows()).isEqualTo(1);

        ColumnBatch batch = result.getBatches().get(0);
        String tableName = batch.getColumn(0).getString(0);
        String ddl = batch.getColumn(1).getString(0);
        assertThat(tableName).isEqualTo("showcreate_tbl");
        assertThat(ddl).contains("CREATE TABLE");
        assertThat(ddl).contains("id");
        assertThat(ddl).contains("name");

        coordinator.execute("DROP TABLE showcreate_tbl");
        coordinator.execute("DROP DATABASE showcreate_db");
    }

    @Test
    @Order(89)
    void testTruncateTable() {
        coordinator.execute("CREATE DATABASE truncate_db");
        coordinator.execute("USE truncate_db");
        coordinator.execute("CREATE TABLE truncate_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");

        coordinator.execute("INSERT INTO truncate_tbl VALUES (1, 'Alice')");
        coordinator.execute("INSERT INTO truncate_tbl VALUES (2, 'Bob')");

        QueryResult beforeResult = coordinator.execute("SELECT * FROM truncate_tbl");
        assertThat(beforeResult.isSuccess()).isTrue();
        assertThat(beforeResult.getTotalRows()).isEqualTo(2);

        QueryResult truncResult = coordinator.execute("TRUNCATE TABLE truncate_tbl");
        assertThat(truncResult.isSuccess())
                .describedAs("TRUNCATE TABLE failed: %s", truncResult.getMessage()).isTrue();

        QueryResult afterResult = coordinator.execute("SELECT * FROM truncate_tbl");
        assertThat(afterResult.isSuccess()).isTrue();
        assertThat(afterResult.getTotalRows()).isEqualTo(0);

        coordinator.execute("INSERT INTO truncate_tbl VALUES (3, 'Carol')");
        QueryResult reinsert = coordinator.execute("SELECT * FROM truncate_tbl");
        assertThat(reinsert.isSuccess()).isTrue();
        assertThat(reinsert.getTotalRows()).isEqualTo(1);

        coordinator.execute("DROP TABLE truncate_tbl");
        coordinator.execute("DROP DATABASE truncate_db");
    }

    // =========== Phase 12: Production Readiness Tests ===========

    @Test
    @Order(91)
    void testConnectionIdUniqueness() {
        io.netty.buffer.ByteBuf pkt1 = io.github.xinfra.lab.adb.fe.mysql.HandshakePacket.build(0);
        io.netty.buffer.ByteBuf pkt2 = io.github.xinfra.lab.adb.fe.mysql.HandshakePacket.build(0);

        pkt1.skipBytes(4); // header
        pkt1.readByte();   // protocol version
        while (pkt1.readByte() != 0) {} // server version
        int connId1 = pkt1.readIntLE();

        pkt2.skipBytes(4);
        pkt2.readByte();
        while (pkt2.readByte() != 0) {}
        int connId2 = pkt2.readIntLE();

        assertThat(connId1).isNotEqualTo(connId2);
        pkt1.release();
        pkt2.release();
    }

    @Test
    @Order(92)
    void testUserManagerNoAuth() {
        io.github.xinfra.lab.adb.fe.mysql.UserManager um =
                new io.github.xinfra.lab.adb.fe.mysql.UserManager();
        assertThat(um.isAuthEnabled()).isFalse();
        assertThat(um.authenticate("anyone", null, new byte[8])).isTrue();
    }

    @Test
    @Order(93)
    void testUserManagerWithAuth() {
        io.github.xinfra.lab.adb.fe.mysql.UserManager um =
                new io.github.xinfra.lab.adb.fe.mysql.UserManager("secret123");
        assertThat(um.isAuthEnabled()).isTrue();
        assertThat(um.authenticate("nonexistent", null, new byte[8])).isFalse();
    }

    @Test
    @Order(94)
    void testQueryThrottlerRejectsOverLimit() throws Exception {
        QueryThrottler throttler = new QueryThrottler(1);
        assertThat(throttler.acquire()).isTrue();
        assertThat(throttler.acquire(100)).isFalse();
        assertThat(throttler.getRejectedQueries()).isEqualTo(1);
        throttler.release();
        assertThat(throttler.acquire()).isTrue();
        throttler.release();
    }

    @Test
    @Order(95)
    void testGracefulShutdownDoesNotCrash() throws Exception {
        int tempFeMysqlPort = findFreePort();
        int tempFeGrpcPort = findFreePort();
        int tempBeGrpcPort = findFreePort();

        FrontendServer tempFe = new FrontendServer(tempFeMysqlPort, tempFeGrpcPort);
        tempFe.start();

        String tmpDataDir = new File(tempDir, "be_data_shutdown").getAbsolutePath();
        BackendConfig tmpBeConfig = new BackendConfig("localhost", tempBeGrpcPort,
                "localhost", tempFeGrpcPort, tmpDataDir);
        BackendServer tempBe = new BackendServer(tmpBeConfig);
        tempBe.start();
        Thread.sleep(300);

        Coordinator tmpCoord = tempFe.getCoordinator();
        tmpCoord.execute("CREATE DATABASE shutdown_db");
        tmpCoord.execute("USE shutdown_db");
        tmpCoord.execute("CREATE TABLE shutdown_tbl (id INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");
        tmpCoord.execute("INSERT INTO shutdown_tbl VALUES (1)");

        tempBe.stop();
        tempFe.stop();
    }

    @Test
    @Order(96)
    void testRpcExceptionHierarchy() {
        io.github.xinfra.lab.adb.common.exception.RpcException timeout =
                new io.github.xinfra.lab.adb.common.exception.RpcException.RpcTimeoutException(
                        "localhost", 8080, "TestOp", new RuntimeException("test"));
        assertThat(timeout.isRetryable()).isTrue();
        assertThat(timeout.getHost()).isEqualTo("localhost");
        assertThat(timeout.getPort()).isEqualTo(8080);
        assertThat(timeout.getOperation()).isEqualTo("TestOp");

        io.github.xinfra.lab.adb.common.exception.RpcException unavail =
                new io.github.xinfra.lab.adb.common.exception.RpcException.RpcUnavailableException(
                        "host2", 9090, "TestOp2", new RuntimeException("test2"));
        assertThat(unavail.isRetryable()).isTrue();

        io.github.xinfra.lab.adb.common.exception.RpcException permanent =
                new io.github.xinfra.lab.adb.common.exception.RpcException(
                        "host3", 7070, "TestOp3", false, "bad request", null);
        assertThat(permanent.isRetryable()).isFalse();
    }

    @Test
    @Order(97)
    void testMetadataPersistence() throws Exception {
        int tempFeMysqlPort = findFreePort();
        int tempFeGrpcPort = findFreePort();
        int tempBeGrpcPort = findFreePort();
        String metaDir = new File(tempDir, "meta_persist").getAbsolutePath();

        FrontendServer fe1 = new FrontendServer(tempFeMysqlPort, tempFeGrpcPort, metaDir);
        fe1.start();

        String tmpDataDir = new File(tempDir, "be_data_persist").getAbsolutePath();
        BackendConfig tmpBeConfig = new BackendConfig("localhost", tempBeGrpcPort,
                "localhost", tempFeGrpcPort, tmpDataDir);
        BackendServer tempBe = new BackendServer(tmpBeConfig);
        tempBe.start();
        Thread.sleep(300);

        Coordinator coord1 = fe1.getCoordinator();
        coord1.execute("CREATE DATABASE persist_db");
        coord1.execute("USE persist_db");
        coord1.execute("CREATE TABLE persist_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1");
        coord1.execute("INSERT INTO persist_tbl VALUES (1, 'Alice')");

        tempBe.stop();
        fe1.stop();

        int tempFeGrpcPort2 = findFreePort();
        int tempFeMysqlPort2 = findFreePort();
        FrontendServer fe2 = new FrontendServer(tempFeMysqlPort2, tempFeGrpcPort2, metaDir);
        fe2.start();
        Thread.sleep(200);

        Coordinator coord2 = fe2.getCoordinator();
        QueryResult dbResult = coord2.execute("SHOW DATABASES");
        assertThat(dbResult.isSuccess()).isTrue();

        boolean foundDb = false;
        for (ColumnBatch batch : dbResult.getBatches()) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                if ("persist_db".equals(batch.getColumn(0).getString(r))) {
                    foundDb = true;
                }
            }
        }
        assertThat(foundDb).describedAs("persist_db should survive restart").isTrue();

        coord2.execute("USE persist_db");
        QueryResult tableResult = coord2.execute("SHOW TABLES");
        assertThat(tableResult.isSuccess()).isTrue();

        boolean foundTable = false;
        for (ColumnBatch batch : tableResult.getBatches()) {
            for (int r = 0; r < batch.getRowCount(); r++) {
                if ("persist_tbl".equals(batch.getColumn(0).getString(r))) {
                    foundTable = true;
                }
            }
        }
        assertThat(foundTable).describedAs("persist_tbl should survive restart").isTrue();

        fe2.stop();
    }

    @Test
    @Order(98)
    void testBackendDeadDetection() throws Exception {
        Backend backend = feServer.getCatalog().getAllBackends().iterator().next();
        assertThat(backend.isAlive()).isTrue();

        BackendDeadDetector detector = new BackendDeadDetector(feServer.getCatalog());
        detector.start();

        // Backend is alive and heartbeat is recent — should stay alive
        Thread.sleep(200);
        assertThat(backend.isAlive()).isTrue();

        // Verify timeout constant is reasonable
        assertThat(BackendDeadDetector.HEARTBEAT_TIMEOUT_MS).isGreaterThan(0);
        assertThat(BackendDeadDetector.HEARTBEAT_TIMEOUT_MS).isLessThanOrEqualTo(120_000);

        detector.stop();
    }

    @Test
    @Order(99)
    void testQueryTimeoutConstant() {
        assertThat(PlanExecutor.QUERY_TIMEOUT_MS).isGreaterThan(0);
        assertThat(PlanExecutor.QUERY_TIMEOUT_MS).isLessThanOrEqualTo(600_000);
    }

    @Test
    @Order(100)
    void testShowBackends() {
        QueryResult result = coordinator.execute("SHOW BACKENDS");
        assertThat(result.isSuccess()).isTrue();
        assertThat(result.hasData()).isTrue();

        List<ColumnBatch> batches = result.getBatches();
        assertThat(batches).isNotEmpty();

        ColumnBatch batch = batches.get(0);
        assertThat(batch.getRowCount()).isGreaterThanOrEqualTo(1);

        // Verify schema has expected columns
        assertThat(batch.getSchema().getColumnCount()).isEqualTo(8);
        assertThat(batch.getSchema().getColumn(0).getName()).isEqualTo("BackendId");
        assertThat(batch.getSchema().getColumn(1).getName()).isEqualTo("Host");
        assertThat(batch.getSchema().getColumn(2).getName()).isEqualTo("Port");
        assertThat(batch.getSchema().getColumn(3).getName()).isEqualTo("Alive");

        // Verify alive status
        String alive = batch.getColumn(3).getString(0);
        assertThat(alive).isEqualTo("true");
    }

    @Test
    @Order(101)
    void testSlowQueryThreshold() {
        assertThat(Coordinator.SLOW_QUERY_THRESHOLD_MS).isGreaterThan(0);
        assertThat(Coordinator.SLOW_QUERY_THRESHOLD_MS).isLessThanOrEqualTo(60_000);

        // Execute a simple query — should not error
        QueryResult result = coordinator.execute("SHOW DATABASES");
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    @Order(102)
    void testShowTabletStatus() {
        coordinator.execute("CREATE DATABASE IF NOT EXISTS tablet_status_db");
        coordinator.execute("USE tablet_status_db");
        coordinator.execute("CREATE TABLE tablet_status_tbl (id INT, name VARCHAR(64)) "
                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2");

        QueryResult result = coordinator.execute("SHOW TABLET STATUS FROM tablet_status_db.tablet_status_tbl");
        assertThat(result.isSuccess()).describedAs("SHOW TABLET STATUS failed: %s", result.getMessage()).isTrue();
        assertThat(result.hasData()).isTrue();

        List<ColumnBatch> batches = result.getBatches();
        assertThat(batches).isNotEmpty();

        ColumnBatch batch = batches.get(0);
        assertThat(batch.getRowCount()).isGreaterThanOrEqualTo(2);

        assertThat(batch.getSchema().getColumn(0).getName()).isEqualTo("TabletId");
        assertThat(batch.getSchema().getColumn(1).getName()).isEqualTo("Partition");
        assertThat(batch.getSchema().getColumn(2).getName()).isEqualTo("BackendId");
        assertThat(batch.getSchema().getColumn(3).getName()).isEqualTo("Host");
        assertThat(batch.getSchema().getColumn(4).getName()).isEqualTo("Alive");
        assertThat(batch.getSchema().getColumn(5).getName()).isEqualTo("Version");

        coordinator.execute("DROP TABLE tablet_status_tbl");
        coordinator.execute("DROP DATABASE tablet_status_db");
    }
}
