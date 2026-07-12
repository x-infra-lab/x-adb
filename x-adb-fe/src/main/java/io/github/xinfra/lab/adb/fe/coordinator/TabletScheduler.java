package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.grpc.BeClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class TabletScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(TabletScheduler.class);

    private static final int SCHEDULE_INTERVAL_SEC = 5;
    private static final int BATCH_SIZE = 50;

    private final Catalog catalog;
    private final BeClient beClient;
    private final PriorityQueue<TabletSchedCtx> pendingTablets = new PriorityQueue<>();
    private final Set<Long> scheduledTabletIds = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService scheduler;

    public TabletScheduler(Catalog catalog, BeClient beClient) {
        this.catalog = catalog;
        this.beClient = beClient;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "tablet-scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::schedule,
                SCHEDULE_INTERVAL_SEC, SCHEDULE_INTERVAL_SEC, TimeUnit.SECONDS);
        LOG.info("TabletScheduler started (interval={}s)", SCHEDULE_INTERVAL_SEC);
    }

    public void stop() {
        scheduler.shutdown();
    }

    public synchronized void addTablet(TabletSchedCtx ctx) {
        if (!scheduledTabletIds.contains(ctx.getTabletId())) {
            pendingTablets.add(ctx);
            scheduledTabletIds.add(ctx.getTabletId());
        }
    }

    private void schedule() {
        try {
            int processed = 0;
            List<TabletSchedCtx> batch = new ArrayList<>();

            synchronized (this) {
                while (!pendingTablets.isEmpty() && processed < BATCH_SIZE) {
                    TabletSchedCtx ctx = pendingTablets.poll();
                    if (ctx != null) {
                        ctx.adjustPriorityForStarvation();
                        batch.add(ctx);
                        processed++;
                    }
                }
            }

            for (TabletSchedCtx ctx : batch) {
                try {
                    handleTablet(ctx);
                } catch (Exception e) {
                    LOG.warn("Failed to handle tablet {}: {}", ctx.getTabletId(), e.getMessage());
                    ctx.incrementFailedCount();
                    synchronized (this) {
                        pendingTablets.add(ctx);
                    }
                } finally {
                    scheduledTabletIds.remove(ctx.getTabletId());
                }
            }
        } catch (Exception e) {
            LOG.error("TabletScheduler cycle failed", e);
        }
    }

    private void handleTablet(TabletSchedCtx ctx) throws Exception {
        switch (ctx.getType()) {
            case REPLICA_MISSING:
                handleReplicaMissing(ctx);
                break;
            case VERSION_INCOMPLETE:
                handleVersionIncomplete(ctx);
                break;
            case REDUNDANT:
                handleRedundant(ctx);
                break;
            case BALANCE:
                handleBalance(ctx);
                break;
        }
    }

    private void handleReplicaMissing(TabletSchedCtx ctx) throws Exception {
        Database db = catalog.getDatabase(ctx.getDbName());
        Table table = db.getTable(ctx.getTableName());
        if (table == null) return;

        Tablet tablet = findTablet(table, ctx.getTabletId());
        if (tablet == null) return;

        Set<Long> existingBackendIds = new HashSet<>();
        Replica sourceReplica = null;
        for (Replica r : tablet.getReplicas()) {
            existingBackendIds.add(r.getBackendId());
            if (r.isHealthy() && sourceReplica == null) {
                Backend be = catalog.getBackend(r.getBackendId());
                if (be != null && be.isAlive()) {
                    sourceReplica = r;
                }
            }
        }

        if (sourceReplica == null) {
            LOG.warn("No healthy source replica for tablet {}", ctx.getTabletId());
            return;
        }

        Backend destBackend = selectDestBackend(existingBackendIds);
        if (destBackend == null) {
            LOG.warn("No available BE for new replica of tablet {}", ctx.getTabletId());
            return;
        }

        Replica newReplica = new Replica(catalog.nextId(), destBackend.getId());
        newReplica.setState(Replica.State.CLONE);
        tablet.addReplica(newReplica);

        Backend sourceBackend = catalog.getBackend(sourceReplica.getBackendId());
        try {
            beClient.createTablet(destBackend.getHost(), destBackend.getPort(),
                    tablet.getTabletId(), table.getSchema(),
                    table.getKeysType(), table.getSchemaHash());

            beClient.cloneTablet(destBackend.getHost(), destBackend.getPort(),
                    tablet.getTabletId(), sourceBackend.getHost(), sourceBackend.getPort());

            newReplica.setState(Replica.State.NORMAL);
            newReplica.setVersion(sourceReplica.getVersion());
            newReplica.setLastSuccessVersion(sourceReplica.getVersion());

            LOG.info("Clone completed: tablet {} -> BE {} from BE {}",
                    ctx.getTabletId(), destBackend.getId(), sourceBackend.getId());
        } catch (Exception e) {
            LOG.warn("Clone failed for tablet {} to BE {}: {}",
                    ctx.getTabletId(), destBackend.getId(), e.getMessage());
            tablet.removeReplica(newReplica);
            throw e;
        }
    }

    private void handleVersionIncomplete(TabletSchedCtx ctx) throws Exception {
        Database db = catalog.getDatabase(ctx.getDbName());
        Table table = db.getTable(ctx.getTableName());
        if (table == null) return;

        Tablet tablet = findTablet(table, ctx.getTabletId());
        if (tablet == null) return;

        Replica sourceReplica = null;
        List<Replica> behindReplicas = new ArrayList<>();

        for (Replica r : tablet.getReplicas()) {
            if (r.getState() != Replica.State.NORMAL) continue;
            Backend be = catalog.getBackend(r.getBackendId());
            if (be == null || !be.isAlive()) continue;

            if (r.isHealthy()) {
                if (sourceReplica == null || r.getVersion() > sourceReplica.getVersion()) {
                    sourceReplica = r;
                }
            } else {
                behindReplicas.add(r);
            }
        }

        if (sourceReplica == null || behindReplicas.isEmpty()) return;

        Backend sourceBackend = catalog.getBackend(sourceReplica.getBackendId());
        for (Replica behind : behindReplicas) {
            Backend destBackend = catalog.getBackend(behind.getBackendId());
            if (destBackend == null || !destBackend.isAlive()) continue;

            try {
                beClient.cloneTablet(destBackend.getHost(), destBackend.getPort(),
                        tablet.getTabletId(), sourceBackend.getHost(), sourceBackend.getPort());
                behind.setVersion(sourceReplica.getVersion());
                behind.setLastSuccessVersion(sourceReplica.getVersion());
                behind.setLastFailedVersion(-1);
                LOG.info("Version repair: tablet {} replica {} caught up to v{}",
                        ctx.getTabletId(), behind.getReplicaId(), sourceReplica.getVersion());
            } catch (Exception e) {
                LOG.warn("Version repair failed for tablet {} replica {}: {}",
                        ctx.getTabletId(), behind.getReplicaId(), e.getMessage());
            }
        }
    }

    private void handleRedundant(TabletSchedCtx ctx) throws Exception {
        Database db = catalog.getDatabase(ctx.getDbName());
        Table table = db.getTable(ctx.getTableName());
        if (table == null) return;

        Tablet tablet = findTablet(table, ctx.getTabletId());
        if (tablet == null) return;

        int aliveCount = 0;
        for (Replica r : tablet.getReplicas()) {
            Backend be = catalog.getBackend(r.getBackendId());
            if (be != null && be.isAlive() && r.getState() == Replica.State.NORMAL) {
                aliveCount++;
            }
        }

        if (aliveCount <= ctx.getExpectedReplicaNum()) return;

        Replica toRemove = selectReplicaToRemove(tablet, ctx.getExpectedReplicaNum());
        if (toRemove != null) {
            Backend be = catalog.getBackend(toRemove.getBackendId());
            if (be != null && be.isAlive()) {
                try {
                    beClient.dropTablet(be.getHost(), be.getPort(), tablet.getTabletId());
                } catch (Exception e) {
                    LOG.warn("Failed to drop redundant replica on BE {}", be.getId());
                }
            }
            tablet.removeReplica(toRemove);
            LOG.info("Removed redundant replica {} from tablet {}",
                    toRemove.getReplicaId(), ctx.getTabletId());
        }
    }

    private void handleBalance(TabletSchedCtx ctx) throws Exception {
        if (ctx.getDestBackendId() < 0) return;

        Database db = catalog.getDatabase(ctx.getDbName());
        Table table = db.getTable(ctx.getTableName());
        if (table == null) return;

        Tablet tablet = findTablet(table, ctx.getTabletId());
        if (tablet == null) return;

        Backend destBackend = catalog.getBackend(ctx.getDestBackendId());
        if (destBackend == null || !destBackend.isAlive()) return;

        for (Replica r : tablet.getReplicas()) {
            if (r.getBackendId() == destBackend.getId()) return;
        }

        Replica sourceReplica = null;
        for (Replica r : tablet.getReplicas()) {
            if (r.getState() != Replica.State.NORMAL || !r.isHealthy()) continue;
            Backend be = catalog.getBackend(r.getBackendId());
            if (be == null || !be.isAlive()) continue;
            if (sourceReplica == null || r.getVersion() > sourceReplica.getVersion()) {
                sourceReplica = r;
            }
        }

        if (sourceReplica == null) return;

        Backend sourceBackend = catalog.getBackend(sourceReplica.getBackendId());
        Replica newReplica = new Replica(catalog.nextId(), destBackend.getId());
        newReplica.setState(Replica.State.CLONE);
        tablet.addReplica(newReplica);

        try {
            beClient.createTablet(destBackend.getHost(), destBackend.getPort(),
                    tablet.getTabletId(), table.getSchema(),
                    table.getKeysType(), table.getSchemaHash());

            beClient.cloneTablet(destBackend.getHost(), destBackend.getPort(),
                    tablet.getTabletId(), sourceBackend.getHost(), sourceBackend.getPort());

            newReplica.setState(Replica.State.NORMAL);
            newReplica.setVersion(sourceReplica.getVersion());
            newReplica.setLastSuccessVersion(sourceReplica.getVersion());

            LOG.info("Balance clone completed: tablet {} -> BE {} from BE {}",
                    ctx.getTabletId(), destBackend.getId(), sourceBackend.getId());

            // Drop old replica from source to complete migration
            try {
                beClient.dropTablet(sourceBackend.getHost(), sourceBackend.getPort(),
                        tablet.getTabletId());
            } catch (Exception e) {
                LOG.warn("Failed to drop source replica on BE {} for tablet {}",
                        sourceBackend.getId(), ctx.getTabletId());
            }
            tablet.removeReplicaById(sourceReplica.getReplicaId());

            LOG.info("Balance migration completed: tablet {} moved from BE {} to BE {}",
                    ctx.getTabletId(), sourceBackend.getId(), destBackend.getId());
        } catch (Exception e) {
            LOG.warn("Balance clone failed for tablet {} to BE {}: {}",
                    ctx.getTabletId(), destBackend.getId(), e.getMessage());
            tablet.removeReplicaById(newReplica.getReplicaId());
            throw e;
        }
    }

    private Backend selectDestBackend(Set<Long> excludeIds) {
        Collection<Backend> alive = catalog.getAliveBackends();
        Backend best = null;
        for (Backend be : alive) {
            if (excludeIds.contains(be.getId())) continue;
            if (best == null || be.getDiskUsagePercent() < best.getDiskUsagePercent()) {
                best = be;
            }
        }
        return best;
    }

    private Replica selectReplicaToRemove(Tablet tablet, int expected) {
        List<Replica> candidates = new ArrayList<>();
        for (Replica r : tablet.getReplicas()) {
            Backend be = catalog.getBackend(r.getBackendId());
            if (be == null || !be.isAlive()) {
                return r;
            }
            if (r.getState() == Replica.State.CLONE) {
                return r;
            }
            if (!r.isHealthy()) {
                candidates.add(r);
            }
        }

        if (!candidates.isEmpty()) return candidates.get(0);

        if (tablet.getReplicas().size() > expected) {
            return tablet.getReplicas().get(tablet.getReplicas().size() - 1);
        }
        return null;
    }

    private Tablet findTablet(Table table, long tabletId) {
        for (Tablet t : table.getAllTablets()) {
            if (t.getTabletId() == tabletId) return t;
        }
        return null;
    }
}
