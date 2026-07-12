package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ClusterBalancer {

    private static final Logger LOG = LoggerFactory.getLogger(ClusterBalancer.class);

    private static final int BALANCE_INTERVAL_SEC = 60;
    private static final int MAX_BALANCE_TASKS_PER_ROUND = 10;
    private static final double HIGH_THRESHOLD = 0.10;
    private static final double LOW_THRESHOLD = 0.10;

    private final Catalog catalog;
    private final TabletScheduler tabletScheduler;
    private final ScheduledExecutorService scheduler;

    public ClusterBalancer(Catalog catalog, TabletScheduler tabletScheduler) {
        this.catalog = catalog;
        this.tabletScheduler = tabletScheduler;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "cluster-balancer");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::balance,
                BALANCE_INTERVAL_SEC, BALANCE_INTERVAL_SEC, TimeUnit.SECONDS);
        LOG.info("ClusterBalancer started (interval={}s)", BALANCE_INTERVAL_SEC);
    }

    public void stop() {
        scheduler.shutdown();
    }

    public void balance() {
        try {
            doBalance();
        } catch (Exception e) {
            LOG.warn("ClusterBalancer cycle failed", e);
        }
    }

    private void doBalance() {
        Collection<Backend> aliveBackends = catalog.getAliveBackends();
        if (aliveBackends.size() < 2) return;

        Map<Long, Integer> replicaCounts = computeReplicaCounts();
        Map<Long, Double> loadScores = new HashMap<>();

        for (Backend be : aliveBackends) {
            int replicaCount = replicaCounts.getOrDefault(be.getId(), 0);
            double score = computeLoadScore(be, replicaCount, replicaCounts, aliveBackends.size());
            loadScores.put(be.getId(), score);
        }

        double avgScore = 0;
        for (double s : loadScores.values()) avgScore += s;
        avgScore /= loadScores.size();

        List<Backend> highBEs = new ArrayList<>();
        List<Backend> lowBEs = new ArrayList<>();

        for (Backend be : aliveBackends) {
            double score = loadScores.get(be.getId());
            if (score > avgScore * (1 + HIGH_THRESHOLD)) {
                highBEs.add(be);
            } else if (score < avgScore * (1 - LOW_THRESHOLD)) {
                lowBEs.add(be);
            }
        }

        if (highBEs.isEmpty() || lowBEs.isEmpty()) return;

        int tasksGenerated = 0;
        for (Backend highBE : highBEs) {
            if (tasksGenerated >= MAX_BALANCE_TASKS_PER_ROUND) break;

            List<TabletOnBackend> tablets = findTabletsOnBackend(highBE.getId());
            tablets.sort((a, b) -> Long.compare(a.dataSize, b.dataSize));

            for (TabletOnBackend tob : tablets) {
                if (tasksGenerated >= MAX_BALANCE_TASKS_PER_ROUND) break;

                Backend destBE = selectBalanceDest(lowBEs, tob.tablet, loadScores);
                if (destBE == null) continue;

                TabletSchedCtx ctx = new TabletSchedCtx(
                        tob.tablet.getTabletId(), tob.dbName, tob.tableName,
                        TabletSchedCtx.Type.BALANCE, TabletSchedCtx.Priority.LOW,
                        tob.expectedReplicaNum);
                ctx.setDestBackendId(destBE.getId());
                tabletScheduler.addTablet(ctx);
                tasksGenerated++;

                LOG.debug("Balance task: tablet {} from BE {} to BE {}",
                        tob.tablet.getTabletId(), highBE.getId(), destBE.getId());
            }
        }

        if (tasksGenerated > 0) {
            LOG.info("ClusterBalancer generated {} balance tasks", tasksGenerated);
        }
    }

    double computeLoadScore(Backend be, int replicaCount,
                            Map<Long, Integer> allReplicaCounts, int beCount) {
        double diskUsagePercent = be.getDiskUsagePercent();
        double diskUsageScore = diskUsagePercent / 100.0;

        double avgReplicaCount = 0;
        for (int c : allReplicaCounts.values()) avgReplicaCount += c;
        avgReplicaCount = beCount > 0 ? avgReplicaCount / beCount : 1.0;
        if (avgReplicaCount == 0) avgReplicaCount = 1.0;

        double replicaCountScore = replicaCount / avgReplicaCount;

        double capacityCoefficient;
        if (diskUsagePercent < 50) {
            capacityCoefficient = 0.5;
        } else if (diskUsagePercent > 75) {
            capacityCoefficient = 1.0;
        } else {
            capacityCoefficient = 0.5 + 0.5 * (diskUsagePercent - 50) / 25.0;
        }
        double replicaNumCoefficient = 1.0 - capacityCoefficient;

        return capacityCoefficient * diskUsageScore + replicaNumCoefficient * replicaCountScore;
    }

    private Map<Long, Integer> computeReplicaCounts() {
        Map<Long, Integer> counts = new HashMap<>();
        for (String dbName : catalog.getDatabaseNames()) {
            try {
                Database db = catalog.getDatabase(dbName);
                for (Table table : db.getTables()) {
                    for (Tablet tablet : table.getAllTablets()) {
                        for (Replica r : tablet.getReplicas()) {
                            if (r.getState() == Replica.State.NORMAL) {
                                counts.merge(r.getBackendId(), 1, Integer::sum);
                            }
                        }
                    }
                }
            } catch (Exception e) {
                LOG.debug("Skip db {} during replica count", dbName);
            }
        }
        return counts;
    }

    private List<TabletOnBackend> findTabletsOnBackend(long backendId) {
        List<TabletOnBackend> result = new ArrayList<>();
        for (String dbName : catalog.getDatabaseNames()) {
            try {
                Database db = catalog.getDatabase(dbName);
                for (Table table : db.getTables()) {
                    int expectedReplica = table.getDistributionInfo().getBuckets() > 0 ? 1 : 1;
                    for (Tablet tablet : table.getAllTablets()) {
                        for (Replica r : tablet.getReplicas()) {
                            if (r.getBackendId() == backendId && r.getState() == Replica.State.NORMAL) {
                                result.add(new TabletOnBackend(tablet, dbName,
                                        table.getName(), r.getDataSize(), expectedReplica));
                                break;
                            }
                        }
                    }
                }
            } catch (Exception e) {
                LOG.debug("Skip db {} during tablet lookup", dbName);
            }
        }
        return result;
    }

    private Backend selectBalanceDest(List<Backend> lowBEs, Tablet tablet,
                                       Map<Long, Double> loadScores) {
        Set<Long> existingBEs = new HashSet<>();
        for (Replica r : tablet.getReplicas()) {
            existingBEs.add(r.getBackendId());
        }

        Backend best = null;
        double bestScore = Double.MAX_VALUE;
        for (Backend be : lowBEs) {
            if (existingBEs.contains(be.getId())) continue;
            double score = loadScores.getOrDefault(be.getId(), Double.MAX_VALUE);
            if (score < bestScore) {
                bestScore = score;
                best = be;
            }
        }
        return best;
    }

    private static class TabletOnBackend {
        final Tablet tablet;
        final String dbName;
        final String tableName;
        final long dataSize;
        final int expectedReplicaNum;

        TabletOnBackend(Tablet tablet, String dbName, String tableName,
                        long dataSize, int expectedReplicaNum) {
            this.tablet = tablet;
            this.dbName = dbName;
            this.tableName = tableName;
            this.dataSize = dataSize;
            this.expectedReplicaNum = expectedReplicaNum;
        }
    }
}
