package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class TabletChecker {

    private static final Logger LOG = LoggerFactory.getLogger(TabletChecker.class);
    private static final int CHECK_INTERVAL_SEC = 20;
    private static final int DEFAULT_REPLICATION_FACTOR = 3;

    private final Catalog catalog;
    private final TabletScheduler tabletScheduler;
    private final ScheduledExecutorService scheduler;

    public TabletChecker(Catalog catalog, TabletScheduler tabletScheduler) {
        this.catalog = catalog;
        this.tabletScheduler = tabletScheduler;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "tablet-checker");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::check,
                CHECK_INTERVAL_SEC, CHECK_INTERVAL_SEC, TimeUnit.SECONDS);
        LOG.info("TabletChecker started (interval={}s)", CHECK_INTERVAL_SEC);
    }

    public void stop() {
        scheduler.shutdown();
    }

    private void check() {
        try {
            int aliveBackendCount = catalog.getAliveBackends().size();
            int replicationFactor = Math.min(DEFAULT_REPLICATION_FACTOR, aliveBackendCount);

            for (String dbName : catalog.getDatabaseNames()) {
                Database db;
                try {
                    db = catalog.getDatabase(dbName);
                } catch (Exception e) {
                    continue;
                }

                for (Table table : db.getTables()) {
                    for (Tablet tablet : table.getAllTablets()) {
                        checkTablet(tablet, dbName, table.getName(), replicationFactor);
                    }
                }
            }
        } catch (Exception e) {
            LOG.error("TabletChecker scan failed", e);
        }
    }

    private void checkTablet(Tablet tablet, String dbName, String tableName,
                              int replicationFactor) {
        int aliveNormalCount = 0;
        int healthyCount = 0;
        int totalReplicas = tablet.getReplicas().size();

        for (Replica replica : tablet.getReplicas()) {
            if (replica.getState() != Replica.State.NORMAL) continue;
            Backend backend = catalog.getBackend(replica.getBackendId());
            if (backend == null || !backend.isAlive()) continue;
            aliveNormalCount++;
            if (replica.isHealthy()) {
                healthyCount++;
            }
        }

        if (aliveNormalCount < replicationFactor) {
            TabletSchedCtx.Priority priority = aliveNormalCount == 0
                    ? TabletSchedCtx.Priority.VERY_HIGH
                    : (aliveNormalCount < replicationFactor / 2 + 1
                    ? TabletSchedCtx.Priority.HIGH
                    : TabletSchedCtx.Priority.NORMAL);

            tabletScheduler.addTablet(new TabletSchedCtx(
                    tablet.getTabletId(), dbName, tableName,
                    TabletSchedCtx.Type.REPLICA_MISSING, priority, replicationFactor));
        } else if (healthyCount < aliveNormalCount) {
            tabletScheduler.addTablet(new TabletSchedCtx(
                    tablet.getTabletId(), dbName, tableName,
                    TabletSchedCtx.Type.VERSION_INCOMPLETE,
                    TabletSchedCtx.Priority.NORMAL, replicationFactor));
        } else if (aliveNormalCount > replicationFactor) {
            tabletScheduler.addTablet(new TabletSchedCtx(
                    tablet.getTabletId(), dbName, tableName,
                    TabletSchedCtx.Type.REDUNDANT,
                    TabletSchedCtx.Priority.VERY_HIGH, replicationFactor));
        }
    }
}
