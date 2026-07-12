package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import io.github.xinfra.lab.adb.fe.catalog.Database;
import io.github.xinfra.lab.adb.fe.catalog.DynamicPartitionProperty;
import io.github.xinfra.lab.adb.fe.catalog.Partition;
import io.github.xinfra.lab.adb.fe.catalog.Replica;
import io.github.xinfra.lab.adb.fe.catalog.Table;
import io.github.xinfra.lab.adb.fe.catalog.Tablet;
import io.github.xinfra.lab.adb.fe.grpc.BeClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class DynamicPartitionScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicPartitionScheduler.class);
    private static final int SCHEDULE_INTERVAL_SEC = 60;

    private final Catalog catalog;
    private final BeClient beClient;
    private final ScheduledExecutorService scheduler;

    public DynamicPartitionScheduler(Catalog catalog, BeClient beClient) {
        this.catalog = catalog;
        this.beClient = beClient;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "dynamic-partition-scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::run,
                SCHEDULE_INTERVAL_SEC, SCHEDULE_INTERVAL_SEC, TimeUnit.SECONDS);
        LOG.info("DynamicPartitionScheduler started (interval={}s)", SCHEDULE_INTERVAL_SEC);
    }

    public void stop() {
        scheduler.shutdown();
    }

    public void executeTick() {
        run();
    }

    private void run() {
        try {
            for (String dbName : catalog.getDatabaseNames()) {
                Database db;
                try {
                    db = catalog.getDatabase(dbName);
                } catch (Exception e) {
                    continue;
                }

                for (Table table : db.getTables()) {
                    DynamicPartitionProperty prop = table.getDynamicPartitionProperty();
                    if (prop == null || !prop.isEnabled()) continue;

                    try {
                        manageDynamicPartitions(dbName, table, prop);
                    } catch (Exception e) {
                        LOG.error("Failed to manage dynamic partitions for {}.{}", dbName, table.getName(), e);
                    }
                }
            }
        } catch (Exception e) {
            LOG.error("DynamicPartitionScheduler run failed", e);
        }
    }

    private void manageDynamicPartitions(String dbName, Table table, DynamicPartitionProperty prop) {
        LocalDate today = LocalDate.now();

        Set<String> requiredPartitions = new HashSet<>();
        for (int offset = prop.getStart(); offset <= prop.getEnd(); offset++) {
            LocalDate date = prop.getPartitionStartDate(today, offset);
            String partName = prop.getPartitionName(date);
            requiredPartitions.add(partName);
        }

        for (String partName : requiredPartitions) {
            if (table.getPartition(partName) == null) {
                createPartition(table, partName);
            }
        }

        List<Partition> toRemove = new ArrayList<>();
        for (Partition partition : table.getPartitions()) {
            if (!requiredPartitions.contains(partition.getName())
                    && partition.getName().startsWith(prop.getPrefix())) {
                toRemove.add(partition);
            }
        }

        for (Partition partition : toRemove) {
            dropPartition(table, partition);
        }
    }

    private void createPartition(Table table, String partName) {
        Collection<Backend> backends = catalog.getAliveBackends();
        if (backends.isEmpty()) return;

        List<Backend> backendList = new ArrayList<>(backends);
        int buckets = table.getDistributionInfo().getBuckets();
        int replicationFactor = Math.min(3, backendList.size());

        Partition partition = new Partition(catalog.nextId(), partName);
        for (int i = 0; i < buckets; i++) {
            Tablet tablet = new Tablet(catalog.nextId());
            for (int r = 0; r < replicationFactor; r++) {
                int backendIdx = (i + r) % backendList.size();
                Backend backend = backendList.get(backendIdx);
                Replica replica = new Replica(catalog.nextId(), backend.getId());
                tablet.addReplica(replica);

                try {
                    beClient.createTablet(backend.getHost(), backend.getPort(),
                            tablet.getTabletId(), table.getSchema(), table.getKeysType(), table.getSchemaHash());
                } catch (Exception e) {
                    LOG.warn("Failed to create tablet on BE {}:{}", backend.getHost(), backend.getPort(), e);
                }
            }
            partition.addTablet(tablet);
        }
        table.addPartition(partition);
        LOG.info("Created dynamic partition {} for table {}", partName, table.getName());
    }

    private void dropPartition(Table table, Partition partition) {
        for (Tablet tablet : partition.getTablets()) {
            for (Replica replica : tablet.getReplicas()) {
                Backend backend = catalog.getBackend(replica.getBackendId());
                if (backend != null && backend.isAlive()) {
                    try {
                        beClient.dropTablet(backend.getHost(), backend.getPort(), tablet.getTabletId());
                    } catch (Exception e) {
                        LOG.warn("Failed to drop tablet {} on backend {}", tablet.getTabletId(), backend, e);
                    }
                }
            }
        }
        table.removePartition(partition.getName());
        LOG.info("Dropped dynamic partition {} from table {}", partition.getName(), table.getName());
    }
}
