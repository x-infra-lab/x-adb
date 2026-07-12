package io.github.xinfra.lab.adb.fe.coordinator;

import io.github.xinfra.lab.adb.fe.catalog.Backend;
import io.github.xinfra.lab.adb.fe.catalog.Catalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class BackendDeadDetector {

    private static final Logger LOG = LoggerFactory.getLogger(BackendDeadDetector.class);
    public static final long HEARTBEAT_TIMEOUT_MS = 30_000;
    private static final long CHECK_INTERVAL_MS = 10_000;

    private final Catalog catalog;
    private ScheduledExecutorService scheduler;

    public BackendDeadDetector(Catalog catalog) {
        this.catalog = catalog;
    }

    public void start() {
        scheduler = Executors.newSingleThreadScheduledExecutor(
                r -> { Thread t = new Thread(r, "backend-dead-detector"); t.setDaemon(true); return t; });
        scheduler.scheduleAtFixedRate(this::check, CHECK_INTERVAL_MS, CHECK_INTERVAL_MS, TimeUnit.MILLISECONDS);
        LOG.info("BackendDeadDetector started, timeout={}ms, interval={}ms", HEARTBEAT_TIMEOUT_MS, CHECK_INTERVAL_MS);
    }

    public void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    private void check() {
        long now = System.currentTimeMillis();
        for (Backend backend : catalog.getAllBackends()) {
            if (!backend.isAlive()) continue;
            long elapsed = now - backend.getLastHeartbeat();
            if (elapsed > HEARTBEAT_TIMEOUT_MS) {
                backend.setAlive(false);
                LOG.warn("Backend {} marked dead, no heartbeat for {}ms", backend, elapsed);
            }
        }
    }
}
